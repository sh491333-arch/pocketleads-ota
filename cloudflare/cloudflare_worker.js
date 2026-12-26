/** PocketLeads PRO v10.28.22 mail hotfix 1. Setup, migration and test scope are in START-HERE.md.
 * Capacity is a target. Measured live concurrency depends on upstream providers and quotas.
 */

const DEFAULT_GAS_BACKEND_URL = "https://script.google.com/macros/s/AKfycbwkDaFqXqrcylo-dYkQvTTMhgKVJ4cwy5XiF3YNjqJQ7vdZlblOSJbBPJxncrLVFzokvw/exec";
// Commercial Security: CF_EDGE_SECRET is NEVER hardcoded.
// Set it via Cloudflare Dashboard -> Worker -> Settings -> Variables & Secrets -> CF_EDGE_SECRET
function getConfiguredEdgeSecret(env) {
  return String((env && env.CF_EDGE_SECRET) || "").trim();
}
const UNLIMITED_USAGE_LIMIT = 999999999;

// ============================================================================
// TEXTPLATE SMS OTP CONFIGURATION (https://textplate.in/docs)
// 100% Secret-Free Worker Code (exact same architecture as Scrappa API keys):
// - Textplate API Key & Template ID live safely in Google Sheet tab 'OTP SMS Config'
//   and sync server-to-server into Cloudflare Edge RAM via CF_EDGE_SECRET + onEdit push.
// - Optional override: env.TEXTPLATE_API_KEY & env.TEXTPLATE_TEMPLATE_ID in Cloudflare Secrets.
// ============================================================================
const TEXTPLATE_SEND_SMS_URL = "https://api.textplate.in/v1/send-sms";
const SUPER_ADMIN_PHONE = ''; // Owner configured with a Worker secret.
const OTP_TTL_MS = 5 * 60 * 1000;      // 5-minute OTP validity
const OTP_RESEND_COOLDOWN_MS = 30000;  // 30-second resend cooldown
const OTP_MAX_ATTEMPTS = 5;

// In-Memory Edge Caches (persisted across requests within each Cloudflare Edge isolate)
const edgeSessions = new Map();       // keyHash -> { sess, expiresAt }
const edgeLiveCredits = new Map();    // keyHash -> number | 'unlimited'
const edgeKeyCooldowns = new Map();   // apiId -> timestampMs
const edgeRoundRobin = new Map();     // provider -> number
const edgeMetricsDeltas = new Map();  // keyHash -> { firstAt, totalCalls, uCalls, uResults, kCalls, kResults }
let cachedNotifications = { data: null, expiresAt: 0 };
const edgeBootstrapCache = new Map();
const edgeConsumedEvents = new Map();
const edgeErrorLogDedup = new Map();

const edgeTicketsCache = new Map(); // normKey -> { data, expiresAt }

// ============================================================================
// v10.24.00: CLOUDFLARE KV (OPTIONAL PERMANENT EDGE MEMORY) + SWR DASHBOARD CACHES
// Bind a KV Namespace named `PL_KV` in Cloudflare Worker Settings -> Variables.
// If `PL_KV` is not bound yet, every helper silently falls back to Edge RAM.
// ============================================================================
const edgeSaDashCache = { data: null, fetchedAt: 0, expiresAt: 0 };
let edgeBroadcastCache = { data: null, expiresAt: 0 };
let edgePhonePushCache = { data: null, expiresAt: 0 };

// ============================================================================
// v10.24.00 SCALABLE EDGE WRITE-COALESCING QUEUE & IDEMPOTENCY LEDGER
// - Handles 30-50+ simultaneous user credit writes in <20ms without hitting GAS ScriptLock
// - Duplicate txId retries are rejected cleanly (0 double deductions)
// - Coalesces writes per user and flushes to Apps Script with 3x exponential backoff retry + DLQ
// ============================================================================
const edgeWriteQueue = [];
const edgeSeenTxIds = new Map();
const edgeUsedNonces = new Set(); // txId -> timestampMs
let edgeLastFlushAt = 0;
let edgeFlushInFlight = false;



async function flushWriteQueueEdge(env, gasUrl, edgeSecret) {
  if (edgeFlushInFlight || !edgeWriteQueue.length) return;
  edgeFlushInFlight = true;
  edgeLastFlushAt = Date.now();
  const batch = edgeWriteQueue.splice(0, 60);
  const delays = [500, 1500, 3500];
  let lastErr = "";

  for (let attempt = 0; attempt < delays.length; attempt++) {
    try {
      const res = await callAppsScriptBackend(gasUrl, {
        action: "batchFlushWrites",
        edgeSecret: edgeSecret,
        items: batch
      }, 22000);
      if (res && res.status === "ok") {
        edgeFlushInFlight = false;
        return;
      }
      lastErr = (res && (res.message || res.reason)) || "batch_flush_rejected";
    } catch (e) {
      lastErr = String(e && e.message ? e.message : e);
    }
    await new Promise(r => setTimeout(r, delays[attempt]));
  }
  // Dead-letter queue in PL_KV so zero transactions are ever silently lost!
  if (env && env.PL_KV) {
    const dlq = (await kvGetJson(env, "batch_dlq_v1")) || [];
    dlq.unshift({ at: new Date().toISOString(), error: lastErr, count: batch.length, items: batch });
    await kvPutJson(env, "batch_dlq_v1", dlq.slice(0, 25), 7 * 86400);
  }
  edgeFlushInFlight = false;
  if (env && env.PL_KV) {
    try { await persistPendingQueueToKv(env); } catch (_) {}
  }
}

async function persistPendingQueueToKv(env) {
  if (!env || !env.PL_KV) return;
  try {
    if (edgeWriteQueue.length === 0) {
      await kvDelete(env, "pl_pending_write_queue_v1");
    } else {
      await kvPutJson(env, "pl_pending_write_queue_v1", edgeWriteQueue.slice(0, 200), 86400);
    }
  } catch (_) {}
}

async function recoverAndDrainKvQueuesEdge(env, gasUrl, edgeSecret) {
  if (!env || !env.PL_KV || !gasUrl || !edgeSecret) return;
  try {
    const savedQueue = await kvGetJson(env, "pl_pending_write_queue_v1");
    if (Array.isArray(savedQueue) && savedQueue.length) {
      for (const item of savedQueue) {
        if (item && item.txId && !edgeSeenTxIds.has(item.txId)) {
          edgeSeenTxIds.set(item.txId, Date.now());
          edgeWriteQueue.push(item);
        }
      }
      await flushWriteQueueEdge(env, gasUrl, edgeSecret);
    }
    const dlq = await kvGetJson(env, "batch_dlq_v1");
    if (Array.isArray(dlq) && dlq.length) {
      const remaining = [];
      for (const entry of dlq) {
        if (!entry || !Array.isArray(entry.items) || !entry.items.length) continue;
        try {
          const res = await callAppsScriptBackend(gasUrl, {
            action: "batchFlushWrites",
            edgeSecret: edgeSecret,
            items: entry.items
          }, 20000);
          if (!(res && res.status === "ok")) remaining.push(entry);
        } catch (_) {
          remaining.push(entry);
        }
      }
      if (remaining.length) {
        await kvPutJson(env, "batch_dlq_v1", remaining.slice(0, 25), 7 * 86400);
      } else {
        await kvDelete(env, "batch_dlq_v1");
      }
    }
  } catch (_) {}
}


// ============================================================================
// v10.24.01: PL_KV LIVE 7-DAY CREDIT USAGE TRACKER (PER-USER + GLOBAL ALL-USERS)
// ============================================================================
const edgeCreditHist7d = new Map(); // bucketKey -> { 'YYYY-MM-DD': count }
const GLOBAL_CREDIT_HIST_BUCKET = "__GLOBAL_ALL__";
const GLOBAL_CREDIT_HIST_KV_KEY = "credit_hist_GLOBAL_ALL";

function getTodayIsoIst() {
  const now = new Date(Date.now() + 5.5 * 3600 * 1000);
  return now.getUTCFullYear() + "-" + String(now.getUTCMonth() + 1).padStart(2, "0") + "-" + String(now.getUTCDate()).padStart(2, "0");
}

function getLast7DaysIst() {
  const days = [];
  const names = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
  const istNow = Date.now() + 5.5 * 3600 * 1000;
  for (let i = 6; i >= 0; i--) {
    const d = new Date(istNow - i * 86400 * 1000);
    const iso = d.getUTCFullYear() + "-" + String(d.getUTCMonth() + 1).padStart(2, "0") + "-" + String(d.getUTCDate()).padStart(2, "0");
    days.push({ iso, label: names[d.getUTCDay()] });
  }
  return days;
}

function resolveCreditHistBucketEdge(phoneOrKey, fallbackKey) {
  const p1 = normalizeIndianPhone10Edge(phoneOrKey);
  if (p1) return p1;
  const p2 = normalizeIndianPhone10Edge(fallbackKey);
  if (p2) return p2;
  const rawKey = normalizeLicenceKey(phoneOrKey || fallbackKey || "");
  if (rawKey && edgePhoneDirectory.size > 0) {
    for (const [dirPhone, entry] of edgePhoneDirectory.entries()) {
      if (entry && normalizeLicenceKey(entry.key) === rawKey) {
        const dp = normalizeIndianPhone10Edge(dirPhone);
        if (dp) return dp;
      }
    }
  }
  return rawKey || String(phoneOrKey || fallbackKey || "").trim().toUpperCase();
}

function pruneCreditHist7d(hist) {
  const out = {};
  const keep = new Set(getLast7DaysIst().map(d => d.iso));
  if (hist && typeof hist === "object") {
    for (const [k, v] of Object.entries(hist)) {
      if (keep.has(k)) {
        const n = Math.max(0, Math.floor(Number(v) || 0));
        if (n > 0) out[k] = n;
      }
    }
  }
  return out;
}

const edgeUsage7dSheetCache = new Map(); // cacheKey -> { hist, totalAllTime, expiresAt }

async function incrementCreditBucket7d(env, ctx, ramKey, kvKey, delta, today) {
  // v10.24.08 Smart Hybrid: 0 KV writes on extraction! Instant Edge RAM update + Google Sheet 'User 7-Day Usage' persists permanently inside existing credit flush.
  let hist = pruneCreditHist7d(edgeCreditHist7d.get(ramKey) || {});
  hist[today] = (Number(hist[today]) || 0) + delta;
  edgeCreditHist7d.set(ramKey, hist);
  return hist;
}

async function recordCreditBurn7dKv(env, ctx, phoneOrKey, amount, fallbackKey) {
  const delta = Math.max(0, Math.floor(Number(amount) || 0));
  if (delta <= 0) return;
  try { await hydratePhoneDirectoryFromKv(env); } catch (_) {}
  const bucket = resolveCreditHistBucketEdge(phoneOrKey, fallbackKey);
  if (!bucket) return;
  const today = getTodayIsoIst();
  await incrementCreditBucket7d(env, ctx, bucket, "credit_hist_" + bucket, delta, today);
  await incrementCreditBucket7d(env, ctx, GLOBAL_CREDIT_HIST_BUCKET, GLOBAL_CREDIT_HIST_KV_KEY, delta, today);
  // Invalidate short Sheet read cache so next dashboard read reflects latest Sheet + RAM
  edgeUsage7dSheetCache.delete("u_" + bucket);
  edgeUsage7dSheetCache.delete("g_all");
}

function sheetDaysToHistMap(res) {
  const out = {};
  if (res && Array.isArray(res.days)) {
    for (const d of res.days) {
      if (d && d.date && Number(d.used) > 0) out[String(d.date)] = Math.floor(Number(d.used));
    }
  }
  return out;
}

function formatCreditHist7dResponse(hist, meta) {
  const clean = pruneCreditHist7d(hist || {});
  const today = getTodayIsoIst();
  const days = getLast7DaysIst().map(d => ({
    date: d.iso,
    label: d.label,
    used: Number(clean[d.iso]) || 0
  }));
  const total7d = days.reduce((sum, d) => sum + d.used, 0);
  const todayUsed = Number(clean[today]) || 0;
  return Object.assign({ status: "ok", total7d, todayUsed, days }, meta || {});
}

async function getCreditUsage7dKv(env, phoneOrKey, fallbackKey, gasUrl, edgeSecret) {
  try { await hydratePhoneDirectoryFromKv(env); } catch (_) {}
  const primary = resolveCreditHistBucketEdge(phoneOrKey, fallbackKey);
  const bucketSet = new Set();
  const addBucket = (v) => {
    const clean = String(v || "").trim().toUpperCase();
    if (clean && clean !== GLOBAL_CREDIT_HIST_BUCKET) bucketSet.add(clean);
    const p10 = normalizeIndianPhone10Edge(v);
    if (p10) bucketSet.add(p10);
  };
  addBucket(primary);
  addBucket(phoneOrKey);
  addBucket(fallbackKey);

  if (edgePhoneDirectory.size > 0) {
    for (const b of Array.from(bucketSet)) {
      const byPhone = edgePhoneDirectory.get(b);
      if (byPhone && byPhone.key) addBucket(byPhone.key);
    }
    for (const [dirPhone, entry] of edgePhoneDirectory.entries()) {
      const eKey = entry && normalizeLicenceKey(entry.key);
      if (eKey && bucketSet.has(eKey)) addBucket(dirPhone);
    }
  }

  // 1. Read authoritative Google Sheet 'User 7-Day Usage' table (45s RAM cache, 0 KV writes!)
  let sheetHist = {};
  let sheetTotalAllTime = 0;
  const cacheKey = "u_" + primary;
  const nowMs = Date.now();
  const cachedSheet = edgeUsage7dSheetCache.get(cacheKey);
  if (cachedSheet && cachedSheet.expiresAt > nowMs) {
    sheetHist = cachedSheet.hist || {};
    sheetTotalAllTime = cachedSheet.totalAllTime || 0;
  } else if (gasUrl) {
    try {
      const sRes = await callAppsScriptBackend(gasUrl, {
        action: "getCreditUsage7d",
        key: fallbackKey || primary,
        phone: primary,
        targetPhone: primary,
        edgeSecret: edgeSecret || ""
      }, 12000);
      if (sRes && sRes.status === "ok") {
        sheetHist = sheetDaysToHistMap(sRes);
        sheetTotalAllTime = Number(sRes.totalAllTime) || 0;
        edgeUsage7dSheetCache.set(cacheKey, { hist: sheetHist, totalAllTime: sheetTotalAllTime, expiresAt: nowMs + 45000 });
      }
    } catch (_) {}
  }

  // 2. Merge live Edge RAM (0ms instant) + Sheet table (+ legacy PL_KV fallback if both 0)
  const ramMerged = {};
  for (const b of bucketSet) {
    const rh = edgeCreditHist7d.get(b) || {};
    for (const [dayIso, v] of Object.entries(rh)) {
      const n = Math.max(0, Math.floor(Number(v) || 0));
      if (n > 0) ramMerged[dayIso] = Math.max(Number(ramMerged[dayIso]) || 0, n);
    }
  }

  const merged = {};
  const allDays = new Set([...Object.keys(sheetHist), ...Object.keys(ramMerged)]);
  for (const dayIso of allDays) {
    const mx = Math.max(Number(sheetHist[dayIso]) || 0, Number(ramMerged[dayIso]) || 0);
    if (mx > 0) merged[dayIso] = mx;
  }

  // Smooth migration: if Sheet + RAM are empty, read legacy PL_KV (read-only, 0 writes)
  if (Object.keys(merged).length === 0 && env && env.PL_KV && primary) {
    const legacyKv = (await kvGetJson(env, "credit_hist_" + primary)) || {};
    for (const [dayIso, v] of Object.entries(legacyKv)) {
      const n = Math.max(0, Math.floor(Number(v) || 0));
      if (n > 0) merged[dayIso] = n;
    }
  }

  if (Object.keys(merged).length > 0 && primary) edgeCreditHist7d.set(primary, merged);
  return formatCreditHist7dResponse(merged, { scope: "user", user: primary, totalAllTime: sheetTotalAllTime, source: "hybrid_sheet_ram" });
}

async function getCreditUsage7dGlobalKv(env, gasUrl, edgeSecret) {
  const nowMs = Date.now();
  let sheetHist = {};
  let sheetTotalAllTime = 0;
  const cachedSheet = edgeUsage7dSheetCache.get("g_all");
  if (cachedSheet && cachedSheet.expiresAt > nowMs) {
    sheetHist = cachedSheet.hist || {};
    sheetTotalAllTime = cachedSheet.totalAllTime || 0;
  } else if (gasUrl) {
    try {
      const sRes = await callAppsScriptBackend(gasUrl, {
        action: "getCreditUsage7d",
        scope: "all",
        allUsers: true,
        edgeSecret: edgeSecret || ""
      }, 14000);
      if (sRes && sRes.status === "ok") {
        sheetHist = sheetDaysToHistMap(sRes);
        sheetTotalAllTime = Number(sRes.totalAllTime) || 0;
        edgeUsage7dSheetCache.set("g_all", { hist: sheetHist, totalAllTime: sheetTotalAllTime, expiresAt: nowMs + 45000 });
      }
    } catch (_) {}
  }

  const ramHist = edgeCreditHist7d.get(GLOBAL_CREDIT_HIST_BUCKET) || {};
  const best = {};
  const dayKeys = new Set([...Object.keys(ramHist), ...Object.keys(sheetHist)]);
  for (const dayIso of dayKeys) {
    const mx = Math.max(Math.floor(Number(ramHist[dayIso]) || 0), Math.floor(Number(sheetHist[dayIso]) || 0));
    if (mx > 0) best[dayIso] = mx;
  }
  if (Object.keys(best).length === 0 && env && env.PL_KV) {
    const legacyKv = (await kvGetJson(env, GLOBAL_CREDIT_HIST_KV_KEY)) || {};
    for (const [dayIso, v] of Object.entries(legacyKv)) {
      const n = Math.max(0, Math.floor(Number(v) || 0));
      if (n > 0) best[dayIso] = n;
    }
  }
  if (Object.keys(best).length > 0) edgeCreditHist7d.set(GLOBAL_CREDIT_HIST_BUCKET, best);
  return formatCreditHist7dResponse(best, { scope: "all", user: "ALL_USERS", totalAllTime: sheetTotalAllTime, source: "hybrid_sheet_ram" });
}

const edgePartnerDashCache = new Map(); // phone10 -> { data, fetchedAt, expiresAt }
let kvPhoneDirHydrated = false;
const SUPER_ADMIN_TOKEN_TTL_MS = 7 * 24 * 60 * 60 * 1000; // 7 days (v10.26.00 SC-02 hardened TTL)

async function kvGetJson(env, key) {
  try {
    if (!env || !env.PL_KV || typeof env.PL_KV.get !== "function") return null;
    const raw = await env.PL_KV.get(key);
    if (!raw) return null;
    return JSON.parse(raw);
  } catch (_) {
    return null;
  }
}


// ============================================================================
// v10.24.09 NATIVE FIREBASE CLOUD MESSAGING (FCM HTTP v1) 1-SECOND DISPATCHER
// - Uses Cloudflare Worker Secret: FCM_SERVICE_ACCOUNT_JSON (one-time free Spark setup)
// - Pure WebCrypto RS256 OAuth2 JWT signer (0 external dependencies, 50m RAM token cache)
// - Supports uploaded banner images (getnotifimage HTTPS URL) & direct image URLs
// ============================================================================
let edgeFcmTokenCache = { accessToken: "", projectId: "", expiresAt: 0 };

function base64UrlEncodeBytes(bytes) {
  let bin = "";
  for (let i = 0; i < bytes.length; i++) bin += String.fromCharCode(bytes[i]);
  return btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

function base64UrlEncodeStr(str) {
  return base64UrlEncodeBytes(new TextEncoder().encode(str));
}

function parseFcmServiceAccount(env) {
  try {
    if (env && env.FCM_SERVICE_ACCOUNT_JSON) {
      const parsed = typeof env.FCM_SERVICE_ACCOUNT_JSON === "string"
        ? JSON.parse(env.FCM_SERVICE_ACCOUNT_JSON)
        : env.FCM_SERVICE_ACCOUNT_JSON;
      if (parsed && parsed.project_id && parsed.client_email && parsed.private_key) {
        return {
          projectId: String(parsed.project_id).trim(),
          clientEmail: String(parsed.client_email).trim(),
          privateKey: String(parsed.private_key).replace(/\\n/g, "\n").trim()
        };
      }
    }
    if (env && env.FCM_PROJECT_ID && env.FCM_CLIENT_EMAIL && env.FCM_PRIVATE_KEY) {
      return {
        projectId: String(env.FCM_PROJECT_ID).trim(),
        clientEmail: String(env.FCM_CLIENT_EMAIL).trim(),
        privateKey: String(env.FCM_PRIVATE_KEY).replace(/\\n/g, "\n").trim()
      };
    }
  } catch (_) {}
  return null;
}

async function getFcmAccessTokenEdge(env) {
  const sa = parseFcmServiceAccount(env);
  if (!sa) return null;
  const nowMs = Date.now();
  if (edgeFcmTokenCache.accessToken && edgeFcmTokenCache.projectId === sa.projectId && edgeFcmTokenCache.expiresAt > nowMs) {
    return { accessToken: edgeFcmTokenCache.accessToken, projectId: sa.projectId };
  }
  const pemBody = sa.privateKey
    .replace(/-----BEGIN PRIVATE KEY-----/g, "")
    .replace(/-----END PRIVATE KEY-----/g, "")
    .replace(/\s+/g, "");
  const binStr = atob(pemBody);
  const keyBuf = new Uint8Array(binStr.length);
  for (let i = 0; i < binStr.length; i++) keyBuf[i] = binStr.charCodeAt(i);

  const cryptoKey = await crypto.subtle.importKey(
    "pkcs8",
    keyBuf.buffer,
    { name: "RSASSA-PKCS1-v1_5", hash: "SHA-256" },
    false,
    ["sign"]
  );

  const iat = Math.floor(nowMs / 1000);
  const headerB64 = base64UrlEncodeStr(JSON.stringify({ alg: "RS256", typ: "JWT" }));
  const claimB64 = base64UrlEncodeStr(JSON.stringify({
    iss: sa.clientEmail,
    scope: "https://www.googleapis.com/auth/firebase.messaging",
    aud: "https://oauth2.googleapis.com/token",
    iat: iat,
    exp: iat + 3500
  }));
  const signingInput = headerB64 + "." + claimB64;
  const sigBuf = await crypto.subtle.sign("RSASSA-PKCS1-v1_5", cryptoKey, new TextEncoder().encode(signingInput));
  const jwt = signingInput + "." + base64UrlEncodeBytes(new Uint8Array(sigBuf));

  const tokRes = await fetch("https://oauth2.googleapis.com/token", {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: "grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer&assertion=" + encodeURIComponent(jwt)
  });
  if (!tokRes.ok) return null;
  const tokJson = await tokRes.json();
  if (!tokJson || !tokJson.access_token) return null;
  edgeFcmTokenCache = {
    accessToken: tokJson.access_token,
    projectId: sa.projectId,
    expiresAt: nowMs + 50 * 60 * 1000
  };
  return { accessToken: tokJson.access_token, projectId: sa.projectId };
}

async function dispatchFcmPushEdge(env, pushItem) {
  try {
    if (!pushItem || !env || !env.PL_KV) return { sent: 0, skipped: true };
    const auth = await getFcmAccessTokenEdge(env);
    if (!auth) return { sent: 0, configured: false };
    const devMap = await scaleDevices(env);
    const seg = String(pushItem.segment || "all").trim().toLowerCase();
    const targetPhones = Array.isArray(pushItem.targetPhones) ? pushItem.targetPhones : [];
    const tokenEntries = [];
    const seenTok = new Set();
    for (const [devKey, dev] of Object.entries(devMap)) {
      if (!dev || !dev.fcmToken) continue;
      const tok = String(dev.fcmToken).trim();
      if (!tok || seenTok.has(tok)) continue;
      if (seg !== "all" || targetPhones.length) {
        if (!targetPhones.length || !dev.phone10 || !targetPhones.includes(dev.phone10)) continue;
      }
      seenTok.add(tok);
      tokenEntries.push({ devKey, tok });
    }
    if (!tokenEntries.length && seg !== "all") return { sent: 0, configured: true, devices: 0 };

    const fcmEndpoint = "https://fcm.googleapis.com/v1/projects/" + encodeURIComponent(auth.projectId) + "/messages:send";
    const imgUrl = String(pushItem.imageUrl || "").startsWith("http") ? String(pushItem.imageUrl) : "";
    const pushIdStr = String(pushItem.id || ("push_" + Date.now())).slice(0, 64);
    const dataPayload = {
      publishedMs: String(pushTime15(pushItem)||Date.now()),
      pushId: pushIdStr,
      title: String(pushItem.title || "PocketLeads PRO").slice(0, 120),
      message: String(pushItem.message || "").slice(0, 400),
      imageUrl: imgUrl,
      ctaText: String(pushItem.ctaText || "Open PocketLeads").slice(0, 36),
      ctaUrl: String(pushItem.ctaUrl || "").slice(0, 300)
    };

    // Data messages let the native service acknowledge actual notification posts.
    const buildFcmMessage = (token,receipt,phone) => ({message:{token,
      android:{priority:"HIGH",ttl:"604800s"},data:{...dataPayload, receipt,recipient:String(phone||"")}
    }});

    // 1. Direct token delivery for EVERY registered device
    let sent = 0;
    let deadPruned = 0;
    const deadDevKeys = [];
    const chunkSize = 6;
    for (let i = 0; i < tokenEntries.length; i += chunkSize) {
      const slice = tokenEntries.slice(i, i + chunkSize);
      await Promise.allSettled(slice.map(async ({ devKey, tok }) => {
        const receipt = await pushReceipt(env,pushIdStr,devKey);
        let response;
        const abort=new AbortController(),timer=setTimeout(()=>abort.abort(),10000);
        try {
          response=await fetch(fcmEndpoint,{signal:abort.signal,method:'POST',headers:{Authorization:'Bearer '+auth.accessToken,'Content-Type':'application/json'},body:JSON.stringify(buildFcmMessage(tok,receipt,devMap[devKey].phone10))});
          if(response.ok) sent++;
          else if(response.status===404 && /UNREGISTERED/.test(await response.text())) deadDevKeys.push(devKey);
        } finally {
          clearTimeout(timer);
          if(response?.body&&!response.bodyUsed)await response.body.cancel().catch(()=>{});
          await recordPushEvent(env,receipt,response?.ok?'sent':'failed');
        }
      }));
    }

    // Auto-prune uninstalled/dead FCM tokens so future broadcasts stay fast & accurate
    if (deadDevKeys.length > 0 && env && env.PL_KV) {
      try {
        for (const dk of deadDevKeys) {
          if (devMap[dk]) {
            delete devMap[dk];
            deadPruned++;
          }
        }
        if (deadPruned > 0) {
          if(scaleOn(env)){for(const dk of deadDevKeys)await scaleRegister(env,dk,null);}
          else await kvPutJson(env, "push_devices_v1", devMap, 180 * 86400);
        }
      } catch (_) {}
    }

    return { sent, failed:tokenEntries.length-sent, directSent:sent, deadPruned,
      configured: true,
      devices: tokenEntries.length,
      mode:"direct_tokens"
    };
  } catch (_) {
    return { sent: 0, error: true };
  }
}

const edgeNotifImgCache = new Map();
const edgeOtaMetaCacheByChannel = { live: { data: null, expiresAt: 0 }, beta: { data: null, expiresAt: 0 } }; // imgId -> dataUri (0ms RAM CDN, bypasses KV propagation delay!)
let edgeKvWritePausedUntil = 0;

async function kvPutJson(env, key, value, ttlSec) {
  try {
    if (!env || !env.PL_KV || typeof env.PL_KV.put !== "function") return false;
    if (edgeKvWritePausedUntil && Date.now() < edgeKvWritePausedUntil) return false;
    const opts = ttlSec && Number(ttlSec) >= 60 ? { expirationTtl: Math.floor(Number(ttlSec)) } : undefined;
    await env.PL_KV.put(key, JSON.stringify(value), opts);
    return true;
  } catch (e) {
    const msg = String(e && e.message ? e.message : e).toLowerCase();
    if (msg.includes("limit") || msg.includes("quota") || msg.includes("429") || msg.includes("exceeded")) {
      edgeKvWritePausedUntil = Date.now() + 15 * 60 * 1000;
    }
    return false;
  }
}

async function kvDelete(env, key) {
  try {
    if (!env || !env.PL_KV || typeof env.PL_KV.delete !== "function") return false;
    await env.PL_KV.delete(key);
    return true;
  } catch (_) {
    return false;
  }
}

function getSuperAdminPhoneEdge(env) {
  const fromEnv = env && env.SUPER_ADMIN_PHONE ? normalizeIndianPhone10Edge(env.SUPER_ADMIN_PHONE) : "";
  return fromEnv || SUPER_ADMIN_PHONE;
}

function toBase64UrlStrEdge(str) {
  const bytes = new TextEncoder().encode(String(str));
  let bin = "";
  for (let i = 0; i < bytes.length; i++) bin += String.fromCharCode(bytes[i]);
  return btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/g, "");
}

function fromBase64UrlStrEdge(b64u) {
  let b64 = String(b64u || "").replace(/-/g, "+").replace(/_/g, "/");
  while (b64.length % 4) b64 += "=";
  const bin = atob(b64);
  const bytes = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
  return new TextDecoder().decode(bytes);
}

async function hmacSha256Base64UrlEdge(secret, message) {
  const enc = new TextEncoder();
  const key = await crypto.subtle.importKey(
    "raw",
    enc.encode(String(secret)),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"]
  );
  const sig = await crypto.subtle.sign("HMAC", key, enc.encode(String(message)));
  const bytes = new Uint8Array(sig);
  let bin = "";
  for (let i = 0; i < bytes.length; i++) bin += String.fromCharCode(bytes[i]);
  return btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/g, "");
}

async function createSignedAdminTokenEdge(edgeSecret, phone10, deviceId) {
  const now = Date.now();
  const payload = {
    p: String(phone10 || ""),
    d: String(deviceId || "").slice(0, 80),
    iat: now,
    exp: now + SUPER_ADMIN_TOKEN_TTL_MS,
    v: 1
  };
  const payloadB64 = toBase64UrlStrEdge(JSON.stringify(payload));
  const sig = await hmacSha256Base64UrlEdge(String(edgeSecret) + "|SA_V1", payloadB64);
  return payloadB64 + "." + sig;
}

// v10.26.00 DI-02: Optional Atomic Cloudflare D1 Credit Ledger (auto-active when env.DB is bound)


// v10.26.00 VE-01: Edge Binding & Production Health Diagnostics

// ============================================================================
// v10.26.01 ENTERPRISE EDGE RATE LIMITER & BRUTE-FORCE AUTO-BAN (Server-Side)
// Protects against OTP bombing, DDoS, credential stuffing & Super Admin probing
// ============================================================================
const edgeIpRateMap = new Map();       // bucketKey -> { count, resetAt }
const edgeAdminFailMap = new Map();    // ip -> { fails, bannedUntil }

function getClientIpEdge(request) {
  return String(
    request.headers.get("CF-Connecting-IP") ||
    request.headers.get("X-Forwarded-For") ||
    "unknown"
  ).split(",")[0].trim().slice(0, 64);
}

function timingSafeEqualEdge(a, b) {
  const s1 = String(a || "");
  const s2 = String(b || "");
  if (!s1 || !s2 || s1.length !== s2.length) return false;
  let diff = 0;
  for (let i = 0; i < s1.length; i++) diff |= s1.charCodeAt(i) ^ s2.charCodeAt(i);
  return diff === 0;
}

function isBlockedSsrfHostEdge(hostname) {
  const h = String(hostname || "").trim().toLowerCase().replace(/^\[|\]$/g, "");
  if (!h) return true;
  if (h === "localhost" || h.endsWith(".localhost") || h.endsWith(".local") || h.endsWith(".internal") || h.endsWith(".lan")) return true;
  if (h === "::1" || h === "0:0:0:0:0:0:0:1" || h.startsWith("fe80:") || h.startsWith("fc") || h.startsWith("fd")) return true;
  // Block all raw IPv4 literals (private, loopback, link-local metadata 169.254.169.254, and raw IP bypasses)
  if (/^\d{1,3}(?:\.\d{1,3}){3}$/.test(h)) return true;
  if (h.includes(":")) return true;
  return false;
}

async function enforceEdgeRateLimitV1(request, env, action) {
  const ip = getClientIpEdge(request);
  const now = Date.now();
  const act = String(action || "").toLowerCase();

  // Check 15-min Super Admin brute-force ban first
  if (act.startsWith("superadmin")) {
    const failRec = edgeAdminFailMap.get(ip);
    if (failRec && failRec.bannedUntil > now) {
      const waitSec = Math.max(1, Math.ceil((failRec.bannedUntil - now) / 1000));
      return { blocked: true, retryAfterSec: waitSec, reason: "admin_bruteforce_ban" };
    }
    if (env && env.PL_KV) {
      try {
        const kvBan = await env.PL_KV.get("rl_saban:" + ip);
        if (kvBan && Number(kvBan) > now) {
          return { blocked: true, retryAfterSec: Math.max(1, Math.ceil((Number(kvBan) - now) / 1000)), reason: "admin_bruteforce_ban" };
        }
      } catch (_) {}
    }
  }

  // Tiered per-IP 60-second sliding limits
  let limit = 120;
  let tier = "gen";
  if (/^(sendotp|verifyotp|login|activate|register|requestotp|otp|registerpushdevice|unregisterpushdevice)/.test(act)) {
    limit = 12;
    tier = "auth";
  } else if (act.startsWith("superadmin")) {
    limit = 30;
    tier = "admin";
  } else if (act === "edgebatchenrichwebsites" || act === "edgebatchfetchplaceids" || act === "edgecacheplaceids") {
    limit = 30;
    tier = "enrich";
  }

  const split=scaleOn(env)&&request.headers.get('X-Session-Token')&&['scalereserve','scalesettle','providerproxy','edgebatchenrichwebsites','finishproviderattempt','beginextraction','getapiconfig'].includes(act);
  if(split && act==='edgebatchenrichwebsites')limit=240; // authenticated traffic is checked again after validation
  if(split && ['scalereserve','scalesettle'].includes(act))tier='receipt';
  const bucketKey = tier + ":" + ip+(split?':'+request.headers.get('X-Session-Token').slice(-32):'');
  let rec = edgeIpRateMap.get(bucketKey);
  if (!rec || now >= rec.resetAt) {
    rec = { count: 1, resetAt: now + 60000 };
    edgeIpRateMap.set(bucketKey, rec);
    if (edgeIpRateMap.size > 5000) {
      const firstKey = edgeIpRateMap.keys().next().value;
      if (firstKey) edgeIpRateMap.delete(firstKey);
    }
  } else {
    rec.count += 1;
  }

  if (rec.count > limit) {
    const retryAfterSec = Math.max(1, Math.ceil((rec.resetAt - now) / 1000));
    return { blocked: true, retryAfterSec, reason: "edge_rate_limited_" + tier };
  }
  return { blocked: false, ip };
}

async function recordAdminAuthFailureEdge(request, env) {
  const ip = getClientIpEdge(request);
  const now = Date.now();
  const cur = edgeAdminFailMap.get(ip) || { fails: 0, bannedUntil: 0 };
  cur.fails += 1;
  if (cur.fails >= 5) {
    cur.bannedUntil = now + 15 * 60 * 1000; // 15-minute auto-ban
    cur.fails = 0;
    if (env && env.PL_KV) {
      try { await env.PL_KV.put("rl_saban:" + ip, String(cur.bannedUntil), { expirationTtl: 900 }); } catch (_) {}
    }
  }
  edgeAdminFailMap.set(ip, cur);
}


// v10.26.08: Event-Driven Instant Sync (Sheet / Super Admin / Partner -> Mobile APK in <1s, ZERO Polling!)
function clearUserEdgeCaches(phoneOrKey) {
  const raw = String(phoneOrKey || "").trim();
  if (!raw) return;
  const p10 = normalizeIndianPhone10Edge(raw);
  const kNorm = normalizeLicenceKey(raw);
  const candidates = new Set([raw, p10, kNorm].filter(Boolean));
  for (const k of Array.from(edgeSessions.keys())) {
    for (const c of candidates) {
      if (k === c || k.startsWith(c + "|")) edgeSessions.delete(k);
    }
  }
  for (const k of Array.from(edgeBootstrapCache.keys())) {
    for (const c of candidates) {
      if (k === c || k.startsWith(c + "|")) edgeBootstrapCache.delete(k);
    }
  }
  for (const c of candidates) {
    edgeLiveCredits.delete(c);
  }
}

async function dispatchSilentSyncPushEdge(env, targetPhones, reason = "account_updated") {
  try {
    if (!env || !env.PL_KV) return { sent: 0, skipped: true };
    const cleanPhones = Array.from(new Set(
      (Array.isArray(targetPhones) ? targetPhones : [targetPhones])
        .map(p => normalizeIndianPhone10Edge(p))
        .filter(Boolean)
    )).slice(0, 40);
    if (!cleanPhones.length) return { sent: 0, skipped: true };
    const auth = await getFcmAccessTokenEdge(env);
    if (!auth) return { sent: 0, configured: false };
    const devMap = await scaleDevices(env);
    const tokens = [];
    const seen = new Set();
    for (const dev of Object.values(devMap)) {
      if (!dev || !dev.fcmToken || !dev.phone10) continue;
      if (!cleanPhones.includes(dev.phone10)) continue;
      const tok = String(dev.fcmToken).trim();
      if (!tok || seen.has(tok)) continue;
      seen.add(tok);
      tokens.push(tok);
    }
    if (!tokens.length) return { sent: 0, devices: 0 };
    const fcmEndpoint = "https://fcm.googleapis.com/v1/projects/" + encodeURIComponent(auth.projectId) + "/messages:send";
    const ts = String(Date.now());
    let sent = 0;
    await Promise.allSettled(tokens.map(async (tok) => {
      try {
        const r = await fetch(fcmEndpoint, {
          method: "POST",
          headers: {
            "Authorization": "Bearer " + auth.accessToken,
            "Content-Type": "application/json"
          },
          body: JSON.stringify({
            message: {
              token: tok,
              android: { priority: "HIGH", ttl: "3600s" },
              data: {
                type: "PL_SILENT_SYNC",
                reason: String(reason || "account_updated"),
                ts
              }
            }
          })
        });
        if (r.ok) sent++;
      } catch (_) {}
    }));
    return { sent, devices: tokens.length };
  } catch (_) {
    return { sent: 0, error: true };
  }
}

function buildEdgeHealthStatus(env) {
  const bindings = {
    PL_KV: !!(env && env.PL_KV),
    DB_D1: !!(env && env.DB),
    CF_EDGE_SECRET: !!(env && String(env.CF_EDGE_SECRET || "").trim().length >= 8),
    RESEND_CONFIGURED: !!String(env?.RESEND_API_KEY||"").trim(),
    RAZORPAY_CHECKOUT: ready22(env),
    RAZORPAY_WEBHOOK_SECRET: !!(env && String(env.RAZORPAY_WEBHOOK_SECRET || "").trim().length >= 8),
    FCM_SERVICE_ACCOUNT_JSON: !!(env && String(env.FCM_SERVICE_ACCOUNT_JSON || "").trim().length > 20),
    SUPER_ADMIN_PHONE_ENV: !!(env && String(env.SUPER_ADMIN_PHONE || "").trim()),
    SUPER_ADMIN_PIN_SET: !!(env && String(env.SUPER_ADMIN_PIN || "").trim().length >= 4),
    GITHUB_OTA_TOKEN: !!(env && String(env.GITHUB_OTA_TOKEN || "").trim().length >= 10)
  };
  const warnings = [];
  if (!bindings.PL_KV) warnings.push("PL_KV namespace not bound: edge state falling back to volatile RAM.");
  if (!bindings.CF_EDGE_SECRET) warnings.push("CF_EDGE_SECRET missing or < 8 chars.");
  if (!bindings.RESEND_CONFIGURED) warnings.push("Mail delivery needs the Resend Worker secret.");
  if (bindings.RAZORPAY_CHECKOUT && !bindings.RAZORPAY_WEBHOOK_SECRET) warnings.push("RAZORPAY_WEBHOOK_SECRET not configured.");
  if (!bindings.SUPER_ADMIN_PHONE_ENV) warnings.push("SUPER_ADMIN_PHONE secret not set (owner login disabled).");
  return {
    status: warnings.length === 0 ? "healthy" : "degraded",
    version: "10.28.22",
    bindings,
    warnings,
    timestamp: new Date().toISOString()
  };
}

// v10.26.01: All-in-One Live Health Check (Cloudflare + Apps Script Ping + GitHub Live/Beta OTA)
const localOps285={since:Date.now(),denied:0,limited:0,tries:0,ok:0,ms:0};
async function health285(env){
  const out={edge:{...localOps285}};
  if(!env.DB||!scaleOn(env))return out;
  try{
    const p=await scalePolicy(env);
    const [accounts,events,sync]=await env.DB.batch([
      env.DB.prepare('SELECT COUNT(*) wallets,SUM(dirty) pending FROM pl_accounts'),
      stmt(env.DB,'SELECT COUNT(DISTINCT CASE WHEN created>? THEN k END) active, COALESCE(SUM(saved),0) saved, COUNT(settled) completed, SUM(CASE WHEN settled IS NULL AND until_ms<=? THEN 1 ELSE 0 END) expired FROM pl_events WHERE created>=?',Date.now()-120000,Date.now(),Date.parse(nightly())),
      env.DB.prepare("SELECT v FROM pl_config WHERE k='health_sync'")
    ]);
    out.db={...accounts.results[0],...events.results[0],lastSync:Number(sync.results[0]?.v)||null,bytes:accounts.meta?.size_after||null,
      reads:p.totals.observed_reads??null,writes:p.totals.observed_writes??null,calls:p.totals.observed_calls??null,
      plan:p.plan,budget:p.budget,estimate:p.estimated,native:p.nativeOnly};
  }catch{out.dbError=true}
  return out;
}
async function buildFullSystemHealthReport(env, gasUrl, edgeSecret, ownerOps=false) {
  const base = buildEdgeHealthStatus(env);
  const saPhone = getSuperAdminPhoneEdge(env);

  const ops=ownerOps?await health285(env):null;
  // 1. Live ping to Google Apps Script (verifies URL + CF_EDGE_SECRET match!)
  let gasCheck = { ok: false, latencyMs: 0, detail: "Not checked" };
  const t0 = Date.now();
  try {
    const res = await callAppsScriptBackend(gasUrl, {
      action: "superAdminDashboard",
      ownerOps,
      edgeSecret: edgeSecret,
      adminPhone: saPhone,
      key: saPhone
    }, 15000);
    gasCheck.latencyMs = Date.now() - t0;
    if (res && res.status === "ok") {
      if(ops&&res.ops285)ops.sheet=res.ops285;
      gasCheck.ok = true;
      gasCheck.detail = "Connected & CF_EDGE_SECRET matched (" + gasCheck.latencyMs + " ms)";
    } else {
      gasCheck.detail = "GAS responded: " + String((res && (res.message || res.reason || res.status)) || "Unknown error");
    }
  } catch (e) {
    gasCheck.latencyMs = Date.now() - t0;
    gasCheck.detail = "GAS ping failed: " + String((e && e.message) || e);
  }

  // 2. Live check on GitHub OTA manifests (Live + Beta)
  const ghBase = "https://raw.githubusercontent.com/sh491333-arch/pocketleads-ota/main/";
  const fetchGhManifest = async (fileName, chName) => {
    try {
      const r = await asset283(env,fileName,0);
      if (!r.ok) return { ok: false, detail: "HTTP " + r.status };
      const rawTxt = (await r.text()).replace(/^\uFEFF/, "").trim();
      const j = JSON.parse(rawTxt);
      const ver = String(j.version || j.buildId || "").trim();
      if (!ver) return { ok: false, detail: "Missing version field" };
      return {
        ok: true,
        version: ver,
        versionCode: Number(j.versionCode || 0),
        buildId: String(j.buildId || ""),
        publishedAt: String(j.publishedAt || j.updatedAt || j.builtAt || ""),
        sizeKb: j.sizeBytes ? Math.round(Number(j.sizeBytes) / 1024) : 0,
        sha256Short: String(j.sha256 || "").slice(0, 14),
        qc: (j && j.qc && typeof j.qc === "object") ? j.qc : null
      };
    } catch (e) {
      if (env && env.PL_KV && chName) {
        try {
          const kvM = await kvGetJson(env, "ota_meta_" + chName + "_v1");
          if (kvM && kvM.version) {
            return { ok: true, version: String(kvM.version), buildId: String(kvM.buildId || ""), sizeKb: kvM.sizeBytes ? Math.round(Number(kvM.sizeBytes) / 1024) : 0, sha256Short: String(kvM.sha256 || "").slice(0, 14), qc: kvM.qc || null, fromKv: true };
          }
        } catch (_) {}
      }
      return { ok: false, detail: String((e && e.message) || e).slice(0, 42) };
    }
  };

  const [githubLive, githubBeta, lastPromoteRaw] = await Promise.all([
    fetchGhManifest("ota-version.json", "live"),
    fetchGhManifest("ota-version-beta.json", "beta"),
    (env && env.PL_KV) ? kvGetJson(env, "ota_last_promote_v1").catch(() => null) : Promise.resolve(null)
  ]);

  const formatIstShort = (isoStr) => {
    try {
      if (!isoStr) return "";
      const d = new Date(isoStr);
      if (isNaN(d.getTime())) return "";
      const ist = new Date(d.getTime() + 5.5 * 3600 * 1000);
      const months = ["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"];
      const dd = String(ist.getUTCDate()).padStart(2, "0");
      const mon = months[ist.getUTCMonth()];
      const yyyy = ist.getUTCFullYear();
      let hh = ist.getUTCHours();
      const mm = String(ist.getUTCMinutes()).padStart(2, "0");
      const ampm = hh >= 12 ? "PM" : "AM";
      hh = hh % 12 || 12;
      return `${dd} ${mon} ${yyyy}, ${hh}:${mm} ${ampm} IST`;
    } catch (_) { return ""; }
  };
  const lastLivePushIso = (lastPromoteRaw && lastPromoteRaw.triggeredAt) || (githubLive && githubLive.publishedAt) || "";
  const lastLivePushIst = formatIstShort(lastLivePushIso);
  const lastPromote = lastPromoteRaw ? Object.assign({}, lastPromoteRaw, { triggeredAtIst: formatIstShort(lastPromoteRaw.triggeredAt) }) : null;

  const ciQc = (githubLive && githubLive.qc) || (githubBeta && githubBeta.qc) || {};
  const hasCiQc = !!((githubLive && githubLive.qc) || (githubBeta && githubBeta.qc));

  // v10.26.02: Server-Driven Dynamic QC Checklist (any new check added here auto-appears in Super Admin UI!)
  const qcChecks = [
    // Group 1: Core Security & Backend
    { id: "pl_kv", group: "Core Security & Backend", label: "PL_KV binding", ok: !!base.bindings.PL_KV, required: true, detail: base.bindings.PL_KV ? "Bound" : "Not Bound" },
    { id: "cf_edge_secret", group: "Core Security & Backend", label: "CF_EDGE_SECRET Guard", ok: !!base.bindings.CF_EDGE_SECRET, required: true, detail: base.bindings.CF_EDGE_SECRET ? "Active" : "Missing" },
    { id: "gas_link", group: "Core Security & Backend", label: "Apps Script Live Link", ok: !!gasCheck.ok, required: true, detail: gasCheck.ok ? (gasCheck.latencyMs + " ms Match") : "Mismatch / Error" },


    ...['releaseKeystoreSigned','splitPincodes','e2eSmokeGate'].map(id=>({id,label:id,group:'Beta build',required:false,ok:githubBeta?.qc?.[id]===true,detail:typeof githubBeta?.qc?.[id]!=='boolean'?'NOT TESTED':githubBeta.qc[id]?'Verified':'Failed'})),
    { id: "gh_live_ota", group: "Build & Release QC", label: "GitHub Live OTA", ok: !!githubLive.ok, required: true, detail: githubLive.ok ? ("v" + githubLive.version + (githubLive.sizeKb ? (" (" + githubLive.sizeKb + " KB)") : "")) : String(githubLive.detail || "Fetch Error") },


    // Group 3: Optional Commercial Modules
    {id:"fcm_push",group:"Configuration",label:"FCM credentials",ok:!!parseFcmServiceAccount(env), required:false,detail:parseFcmServiceAccount(env)?"Configured":"NOT TESTED"},
    { id: "firebase_json", group: "Optional Commercial Modules", label: "APK google-services.json", ok: hasCiQc ? !!ciQc.firebaseGoogleServices : false, required: false, detail: (hasCiQc && ciQc.firebaseGoogleServices) ? "Bundled" : "Optional" },
    { id: "razorpay_webhook", group: "Optional Commercial Modules", label: "Razorpay Auto-Webhook", ok: !!base.bindings.RAZORPAY_WEBHOOK_SECRET, required: false, detail: base.bindings.RAZORPAY_WEBHOOK_SECRET ? "Connected" : "Optional" },
    { id: "d1_db", group: "Optional Commercial Modules", label: "Cloudflare D1 Atomic DB", ok: !!base.bindings.DB_D1, required: false, detail: base.bindings.DB_D1 ? "Bound" : "Optional" },
    { id: "admin_pin", group: "Optional Commercial Modules", label: "Super Admin 6-Digit PIN", ok: !!base.bindings.SUPER_ADMIN_PIN_SET, required: false, detail: base.bindings.SUPER_ADMIN_PIN_SET ? "Enabled" : "Optional" },
    { id: "gh_beta_ota", group: "Optional Commercial Modules", label: "GitHub Beta Channel", ok: !!githubBeta.ok, required: false, detail: githubBeta.ok ? ("v" + githubBeta.version) : "Optional" },
    { id: "last_live_push", group: "Build & Release QC", label: "Last Live Update", ok: !!lastLivePushIst, required: false, detail: lastLivePushIst ? ("v" + (githubLive.version || (lastPromote && lastPromote.promotedVersion) || "?") + " • " + lastLivePushIst) : "Not Pushed Yet" },
    { id: "gh_promote_token", group: "Optional Commercial Modules", label: "1-Click Beta -> Live Token", ok: !!base.bindings.GITHUB_OTA_TOKEN, required: false, detail: base.bindings.GITHUB_OTA_TOKEN ? "Ready (1-Click)" : "Add GITHUB_OTA_TOKEN" },
    { id: "gdrive_sync", group: "Optional Commercial Modules", label: "Google Drive Auto-Replace", ok: hasCiQc ? !!ciQc.driveSyncConfigured : false, required: false, detail: (hasCiQc && ciQc.driveSyncConfigured) ? "Active" : "Optional" }
  ];

  const reqChecks = qcChecks.filter(c => c.required);
  const reqPassed = reqChecks.filter(c => c.ok).length;
  const allCoreOk = reqPassed === reqChecks.length;

  return Object.assign({}, base, {
    overall: allCoreOk ? "ALL_SYSTEMS_OK" : "NEEDS_ATTENTION",
    qcScore: { passed: reqPassed, total: reqChecks.length, allChecks: qcChecks.length },
    qcChecks,
    ...(ownerOps?{ops}:{}),
    appsScript: gasCheck,
    otaUpdateMode: (env && env.PL_KV) ? (String((await env.PL_KV.get("ota_delivery_mode_v1")) || "popup").toLowerCase() === "silent" ? "silent" : "popup") : "popup",
    lastPromote,
    lastLivePushIso,
    lastLivePushIst,
    githubLive,
    githubBeta
  });
}


// v10.26.08: Zero-Risk 1-Click Beta -> Live OTA Promotion Engine (Server-Side Only, Zero Token in APK!)

// v10.26.08: Option B — Cloudflare Edge Turbo Batch Website Email & Social Enricher + Shared PL_KV Domain Cache
const edgeEnrichRamCache = new Map();
const EDGE_ENRICH_JUNK_DOMAINS = /(?:sentry|wixpress|wix\.com|example|domain|yoursite|yourdomain|email\.com|test\.com|localhost|schema\.org|w3\.org|cloudflare|wordpress|getbootstrap|googleapis|googleusercontent|gravatar|godaddy|squarespace|shopify|fontawesome|jsdelivr|unpkg|cdnjs|gstatic|facebook\.com|instagram\.com|twitter\.com|linkedin\.com|tiktok\.com|youtube\.com|google\.com|apple\.com|microsoft\.com|amazonaws\.com|heroku|vercel|netlify|placeholder|mywebsite|company\.com|business\.com|abc\.com|xyz\.com)/i;
const EDGE_ENRICH_SKIP_HOSTS = /^(?:facebook\.com|fb\.com|instagram\.com|instagr\.am|linkedin\.com|twitter\.com|x\.com|youtube\.com|youtu\.be|wa\.me|api\.whatsapp\.com|google\.com|goo\.gl|maps\.app\.goo\.gl|justdial\.com|indiamart\.com|sulekha\.com|practo\.com|zomato\.com|swiggy\.com|magicpin\.in|urbanpro\.com|lybrate\.com|linktr\.ee|bit\.ly|tinyurl\.com|sites\.google\.com|business\.site)$/i;

function edgeDecodeCfEmailHex(hex) {
  try {
    const h = String(hex || "").trim();
    if (h.length < 4 || h.length % 2 !== 0) return "";
    const key = parseInt(h.slice(0, 2), 16);
    let out = "";
    for (let i = 2; i < h.length; i += 2) {
      out += String.fromCharCode(parseInt(h.slice(i, i + 2), 16) ^ key);
    }
    return out;
  } catch (_) {
    return "";
  }
}

function edgeSliceCleanHtml(rawHtml) {
  let s = String(rawHtml || "");
  if (!s) return "";
  if (s.length > 300000) {
    s = s.slice(0, 145000) + "\n" + s.slice(-145000);
  }
  return s
    .replace(/<style[\s\S]*?<\/style>/gi, " ")
    .replace(/<svg[\s\S]*?<\/svg>/gi, " ")
    .replace(/data:image\/[a-z0-9.+-]+;base64,[a-z0-9+/=]{80,}/gi, " ")
    .replace(/\\\//g, "/")
    .replace(/\\u0040|&#64;|&#x40;|%40/gi, "@");
}

function edgeExtractEmailsFromHtml(html) {
  const clean = edgeSliceCleanHtml(html);
  const found = new Set();
  const addIfValid = (raw) => {
    const e = String(raw || "").trim().toLowerCase().replace(/^[.,;:]+|[.,;:]+$/g, "");
    if (!e || e.length > 80 || !e.includes("@")) return;
    if (EDGE_ENRICH_JUNK_DOMAINS.test(e)) return;
    if (/\.(?:png|jpg|jpeg|gif|svg|webp|css|js|woff|ttf|ico|mp4|pdf)$/i.test(e)) return;
    found.add(e);
  };
  // 1. Decode Cloudflare Email Protection (data-cfemail="...")
  const cfRx = /data-cfemail=["']([0-9a-fA-F]{6,160})["']/gi;
  let m;
  while ((m = cfRx.exec(clean)) !== null) {
    addIfValid(edgeDecodeCfEmailHex(m[1]));
  }
  // 2. Explicit mailto: links
  const mailtoRx = /mailto:([a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,12})/gi;
  while ((m = mailtoRx.exec(clean)) !== null) {
    addIfValid(m[1]);
  }
  // 3. Standard & JSON-LD emails
  const rx = /\b[a-zA-Z0-9._%+\-]{1,64}@[a-zA-Z0-9.\-]{2,120}\.[a-zA-Z]{2,12}\b/g;
  while ((m = rx.exec(clean)) !== null) {
    addIfValid(m[0]);
    if (found.size >= 8) break;
  }
  return Array.from(found).slice(0, 5);
}

function edgeExtractSocialsFromHtml(html, siteUrl) {
  const hay = edgeSliceCleanHtml(html) + "\n" + String(siteUrl || "");
  const socials = { facebook: "", instagram: "", linkedin: "", twitter: "", youtube: "" };
  const patterns = [
    ["facebook", /https?:\/\/(?:www\.|m\.|web\.)?(?:facebook|fb)\.com\/(?!sharer|plugins|tr\?|dialog|events|groups|watch|pages\/category|share\.php|login|help|policies)(?:profile\.php\?id=\d+|pages\/[a-zA-Z0-9._\-%]+\/?\d*|people\/[a-zA-Z0-9._\-%]+\/?\d*|[a-zA-Z0-9._\-]{2,80})\/?/i],
    ["instagram", /https?:\/\/(?:www\.)?(?:instagram\.com|instagr\.am)\/(?!p\/|reel\/|reels\/|explore\/|accounts\/|stories\/|tv\/|about\/|developer\/)[a-zA-Z0-9._]{2,60}\/?/i],
    ["linkedin", /https?:\/\/(?:[a-z]{2,3}\.)?linkedin\.com\/(?:company|in|school)\/[a-zA-Z0-9._\-%]{2,100}\/?/i],
    ["twitter", /https?:\/\/(?:www\.|mobile\.)?(?:twitter\.com|x\.com)\/(?!share|intent|home|search|hashtag|i\/|status)[a-zA-Z0-9_]{2,40}\/?/i],
    ["youtube", /https?:\/\/(?:www\.|m\.)?youtube\.com\/(?:@|channel\/|c\/|user\/)[a-zA-Z0-9._\-]{2,80}\/?/i]
  ];
  for (const [k, rx] of patterns) {
    const m = hay.match(rx);
    if (m && m[0]) socials[k] = m[0].replace(/["'<>\\),;\s]+$/, "");
  }
  return socials;
}

function edgeFindSingleContactUrl(html, baseUrl) {
  const rx = /href=["']([^"'#]+(?:contact|reach|support|connect|about|enquiry|inquiry)[^"'#]*)["']/i;
  const m = String(html || "").match(rx);
  if (!m || !m[1]) return "";
  try {
    const u = new URL(m[1], baseUrl);
    const baseHost = new URL(baseUrl).hostname.replace(/^www\./, "");
    if (u.protocol !== "http:" && u.protocol !== "https:") return "";
    if (u.hostname.replace(/^www\./, "") !== baseHost) return "";
    if (/\.(?:pdf|jpg|jpeg|png|gif|zip|mp4|css|js)$/i.test(u.pathname)) return "";
    return u.toString();
  } catch (_) {
    return "";
  }
}

async function edgeFetchCappedHtml(url, timeoutMs = 3500, maxBytes = 160000) {
  const ac = new AbortController();
  const timer = setTimeout(() => ac.abort(), timeoutMs);
  try {
    const res = await fetch(url, {
      method: "GET",
      redirect: "follow",
      signal: ac.signal,
      headers: {
        "User-Agent": "Mozilla/5.0 (Linux; Android 13; Mobile) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Mobile Safari/537.36",
        "Accept": "text/html,application/xhtml+xml;q=0.9,*/*;q=0.5"
      }
    });
    if (!res.ok) return { ok: false, status: res.status };
    const ct = String(res.headers.get("content-type") || "").toLowerCase();
    if (ct && !ct.includes("text/") && !ct.includes("html") && !ct.includes("xml") && !ct.includes("json")) {
      try { res.body && res.body.cancel(); } catch (_) {}
      return { ok: false, status: 415 };
    }
    if (!res.body || typeof res.body.getReader !== "function") {
      const txt = await res.text();
      return { ok: true, url: res.url || url, html: txt.slice(0, maxBytes) };
    }
    const reader = res.body.getReader();
    const decoder = new TextDecoder("utf-8", { fatal: false });
    let out = "";
    let total = 0;
    while (total < maxBytes) {
      const { done, value } = await reader.read();
      if (done) break;
      if (value) {
        total += value.byteLength;
        out += decoder.decode(value, { stream: true });
        if (total >= maxBytes) {
          try { reader.cancel(); } catch (_) {}
          break;
        }
      }
    }
    out += decoder.decode();
    return { ok: true, url: res.url || url, html: out };
  } catch (_) {
    return { ok: false, status: 0 };
  } finally {
    clearTimeout(timer);
  }
}

function turboLinks(html,base){
  const links=new Map(),origin=new URL(base);
  for(const m of html.matchAll(/<a\b[^>]{0,400}?\bhref\s*=\s*["']([^"'#]{1,350})["'][^>]{0,180}>([^<]{0,90})/gi)){
    if(links.size>=12)break;
    const label=m[1]+' '+m[2],rank=/contact|reach|enquir|connect|get-in-touch/i.test(label)?1:/about|support|office|locations/i.test(label)?2:/team|staff|people/i.test(label)?3:0;
    if(!rank)continue;
    try{
      const u=new URL(m[1].replace(/&amp;/gi,'&'),origin);
      if(u.origin===origin.origin&&!u.username&&!u.password&&u.href!==origin.href&&!/\.(pdf|jpg|png|zip|css|js)$/i.test(u.pathname))links.set(u.href,rank);
    }catch(_){}
  }
  return [...links].sort((a,b)=>a[1]-b[1]).slice(0,3).map(x=>x[0]);
}
function scanHtml(input){
  return String(input).replace(/<(style|svg)\b[^>]*>[\s\S]*?<\/\1>/gi,' ').replace(/<script\b([^>]*)>([\s\S]*?)<\/script>/gi,
    (_,attrs,body)=>/ld\+json/i.test(attrs)?body.replace(/\\u0040/gi,'@').replace(/\\\//g,'/'):' ');
}
async function edgeEnrichSingleUrl(rawUrl, env, ctx, phase='', fresh=false) {
  const s = String(rawUrl || "").trim();
  if (!s) return { value: "Can't Access Website", inaccessible: true, socials: {}, edgeBlocked: true };
  let normUrl = s;
  if (!/^https?:\/\//i.test(normUrl)) normUrl = "https://" + normUrl;
  let host = "";
  try {
    const u = new URL(normUrl);
    if (u.protocol !== "http:" && u.protocol !== "https:") return { value: "Can't Access Website", inaccessible: true, socials: {} };
    if (/\.(?:pdf|jpg|jpeg|png|gif|svg|webp|mp4|zip)$/i.test(u.pathname)) return { value: "No Email found", inaccessible: false, socials: {} };
    if (isBlockedSsrfHostEdge(u.hostname)) return { value: "Can't Access Website", inaccessible: true, socials: {} };
    if(u.username||u.password||normUrl.length>2048)return {inaccessible:true,socials:{}};
    u.hash='';
    normUrl=u.href;
    host = u.hostname.toLowerCase().replace(/^www\./, "");
  } catch (_) {
    return { value: "Can't Access Website", inaccessible: true, socials: {} };
  }

  const initialSocials = edgeExtractSocialsFromHtml("", normUrl);
  if (EDGE_ENRICH_SKIP_HOSTS.test(host)) {
    return { value: "No Email found", inaccessible: false, socials: initialSocials, fromEdge: true };
  }

  const identity=(phase||'legacy')+'|'+normUrl;
  const req=new Request('https://api.pocketleadspro.com/__domain/v3/'+encodeURIComponent(identity));
  const remember=entry=>{
    if(edgeEnrichRamCache.size>=500)edgeEnrichRamCache.delete(edgeEnrichRamCache.keys().next().value);
    edgeEnrichRamCache.set(identity,entry);
  };
  let cached=fresh?null:edgeEnrichRamCache.get(identity);
  if(!fresh&&(!cached || cached.until<=Date.now())){
    try{cached=await (await globalThis.caches?.default.match(req))?.json();}catch(_){}
  }
  if(cached?.until>Date.now()+6*86400000 && cached.data){
    remember(cached);
    return {...cached.data,fromCache:true,until:cached.until};
  }
  const first = await edgeFetchCappedHtml(normUrl, phase?3000:3500, phase?230000:480000);
  if (!first.ok || !first.html) {
    return { value: "Can't Access Website", inaccessible: true, socials: initialSocials, edgeBlocked: true, fromEdge: true };
  }

  if(phase)first.html=scanHtml(first.html);
  let emails = edgeExtractEmailsFromHtml(first.html);
  let socials = Object.assign({}, initialSocials, edgeExtractSocialsFromHtml(first.html, first.url || normUrl));

  if (!phase && !emails.length) {
    const contactUrl = edgeFindSingleContactUrl(first.html, first.url || normUrl);
    if (contactUrl && contactUrl !== (first.url || normUrl)) {
      const cPage = await edgeFetchCappedHtml(contactUrl, 2600, 260000);
      if (cPage.ok && cPage.html) {
        emails = edgeExtractEmailsFromHtml(cPage.html);
        const moreSoc = edgeExtractSocialsFromHtml(cPage.html, cPage.url || contactUrl);
        for (const k of Object.keys(socials)) {
          if (!socials[k] && moreSoc[k]) socials[k] = moreSoc[k];
        }
      }
    }
  }

  const result = {
    value: emails.length ? emails.join(", ") : "No Email found",
    inaccessible: false,
    socials,
    links:phase==='home'?turboLinks(first.html,first.url||normUrl):[],
    fromEdge: true
  };
  if(emails.length||Object.values(socials).some(Boolean)){
    const entry={data:result,until:Date.now()+604800000};
    remember(entry);
    if(globalThis.caches?.default)ctx?.waitUntil?.(caches.default.put(req,Response.json(entry,{headers:{'Cache-Control':'public,max-age=604800'}})).catch(()=>{}));
  }
  return result;
}


// ============================================================================
// v10.26.09: PLACE ID TURBO EDGE ENGINE (SCRAPPA ALTERNATE — 3-LAYER HYBRID)
// Layer 1: Edge RAM + PL_KV 30-day shared cache (pl_place_v1:<placeId>)
// Layer 2: Cloudflare Edge direct Google Maps SSR fetch + APP_INITIALIZATION_STATE parser
// Layer 3: Client 4G residential fallback auto-caching back via action=edgecacheplaceids
// ============================================================================
const edgePlaceIdRamCache = new Map();
const EDGE_PLACE_TTL_SEC = 30 * 86400; // 30 days shared cache

function edgeNormalizePlaceIdInput(raw) {
  const s = String(raw || "").trim();
  if (!s) return "";
  try {
    if (/^https?:\/\//i.test(s)) {
      const u = new URL(s);
      const qpid = u.searchParams.get("query_place_id") || u.searchParams.get("place_id") || "";
      if (qpid) return qpid.trim();
      const q = u.searchParams.get("q") || "";
      const mQ = q.match(/place_id:([A-Za-z0-9_\-]+)/i);
      if (mQ && mQ[1]) return mQ[1].trim();
    }
  } catch (_) {}
  const mDirect = s.match(/(?:place_id[:=]|query_place_id=)([A-Za-z0-9_\-]{10,120})/i);
  if (mDirect && mDirect[1]) return mDirect[1].trim();
  if (/^[A-Za-z0-9_\-]{10,120}$/.test(s)) return s;
  return "";
}

function edgeDecodeHtmlEntities(str) {
  return String(str || "")
    .replace(/&amp;/gi, "&")
    .replace(/&quot;/gi, '"')
    .replace(/&#39;|&apos;/gi, "'")
    .replace(/&lt;/gi, "<")
    .replace(/&gt;/gi, ">")
    .replace(/&middot;|&#183;/gi, "·")
    .replace(/&#x([0-9a-fA-F]+);/g, (_, h) => {
      try { return String.fromCodePoint(parseInt(h, 16)); } catch (_) { return ""; }
    })
    .replace(/&#(\d+);/g, (_, d) => {
      try { return String.fromCodePoint(parseInt(d, 10)); } catch (_) { return ""; }
    })
    .replace(/\s+/g, " ")
    .trim();
}

function edgeExtractMetaContent(html, attrName, attrVal) {
  const escVal = attrVal.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const r1 = new RegExp("<meta[^>]+\\b" + attrName + "=['\"]" + escVal + "['\"][^>]+\\bcontent=['\"]([^'\"]*)['\"]", "i");
  const m1 = html.match(r1);
  if (m1 && m1[1]) return edgeDecodeHtmlEntities(m1[1]);
  const r2 = new RegExp("<meta[^>]+\\bcontent=['\"]([^'\"]*)['\"][^>]+\\b" + attrName + "=['\"]" + escVal + "['\"]", "i");
  const m2 = html.match(r2);
  if (m2 && m2[1]) return edgeDecodeHtmlEntities(m2[1]);
  return "";
}

function edgeExtractBalancedJsonAfter(text, markerRegex) {
  const m = markerRegex.exec(text);
  if (!m) return null;
  let start = m.index + m[0].length;
  while (start < text.length && /\s/.test(text[start])) start++;
  const firstCh = text[start];
  if (firstCh !== "[" && firstCh !== "{") return null;
  let depth = 0;
  let inStr = false;
  let esc = false;
  const maxScan = Math.min(text.length, start + 950000);
  for (let i = start; i < maxScan; i++) {
    const c = text[i];
    if (inStr) {
      if (esc) esc = false;
      else if (c === "\\") esc = true;
      else if (c === '"') inStr = false;
      continue;
    }
    if (c === '"') inStr = true;
    else if (c === "[" || c === "{") depth++;
    else if (c === "]" || c === "}") {
      depth--;
      if (depth === 0) {
        try {
          return JSON.parse(text.slice(start, i + 1));
        } catch (_) {
          return null;
        }
      }
    }
  }
  return null;
}

function edgeCleanExternalWebsite(raw) {
  const s = String(raw || "").trim();
  if (!s) return "";
  try {
    let target = s;
    if (/^\/url\?/i.test(target)) target = "https://www.google.com" + target;
    if (!/^https?:\/\//i.test(target) && /^[a-z0-9.-]+\.[a-z]{2,}/i.test(target)) {
      target = "https://" + target;
    }
    const u = new URL(target);
    if (/^(?:www\.)?google\.(?:com|co\.in)$/i.test(u.hostname) && u.pathname === "/url") {
      const q = u.searchParams.get("q") || u.searchParams.get("url") || "";
      if (q) return edgeCleanExternalWebsite(q);
    }
    if (u.protocol !== "http:" && u.protocol !== "https:") return "";
    if (/(?:^|\.)(google\.[a-z.]+|gstatic\.com|googleusercontent\.com|googleapis\.com|ggpht\.com|schema\.org|w3\.org|youtube\.com\/redirect)$/i.test(u.hostname)) {
      return "";
    }
    return u.href;
  } catch (_) {
    return "";
  }
}

function edgeCleanPhone(raw) {
  const s = String(raw || "").replace(/^tel:/i, "").replace(/^\s*(?:phone|call)\s*:?\s*/i, "").trim();
  if (!s) return "";
  const m = s.match(/\+?\d[\d\s().\-–—]{6,18}\d/);
  const cleaned = (m ? m[0] : s).replace(/(?!^\+)\D/g, "");
  const digitsOnly = cleaned.replace(/\D/g, "");
  if (digitsOnly.length < 7 || digitsOnly.length > 15) return "";
  return cleaned;
}

function edgeSplitAddressParts(address) {
  const cleanAddr = String(address || "").replace(/\s+/g, " ").trim();
  const pinMatch = cleanAddr.match(/\b[1-9][0-9]{5}\b/);
  const pincode = pinMatch ? pinMatch[0] : "";
  const parts = cleanAddr.split(",").map(p => p.trim()).filter(Boolean);
  const regionParts = parts.map(p => p.replace(/\b[1-9][0-9]{5}\b/g, "").trim()).filter(Boolean);
  if (/^(india|bharat)$/i.test(regionParts[regionParts.length - 1] || "")) regionParts.pop();
  const withoutPin = cleanAddr.replace(/\b[1-9][0-9]{5}\b/g, "").replace(/\s*,\s*$/, "").trim();
  return {
    address: withoutPin || cleanAddr,
    city: regionParts.length > 1 ? regionParts[regionParts.length - 2] : "",
    state: regionParts.length > 1 ? regionParts[regionParts.length - 1] : "",
    pincode
  };
}

function edgeExtractFromPlaceEntityArray(entity, placeId) {
  if (!Array.isArray(entity)) return null;
  const out = {
    company_name: "",
    address: "",
    phone: "",
    website: "",
    categories: [],
    review: "",
    total_reviews: "",
    latitude: "",
    longitude: "",
    photo_url: "",
    status: "Unknown"
  };

  // Standard Google Maps Place Entity protobuf array slots
  if (typeof entity[11] === "string" && entity[11].trim().length >= 2) {
    out.company_name = entity[11].trim();
  }
  if (typeof entity[39] === "string" && entity[39].trim().length >= 5) {
    out.address = entity[39].trim();
  } else if (typeof entity[18] === "string" && entity[18].trim().length >= 5) {
    let a18 = entity[18].trim();
    if (out.company_name && a18.toLowerCase().startsWith(out.company_name.toLowerCase() + ",")) {
      a18 = a18.slice(out.company_name.length + 1).trim();
    }
    out.address = a18;
  }

  // Categories at entity[13]
  if (Array.isArray(entity[13])) {
    out.categories = entity[13].filter(x => typeof x === "string" && x.trim().length >= 2 && x.trim().length <= 60).map(x => x.trim());
  }

  // Rating & Total Reviews at entity[4] -> [..., rating, reviewCount]
  if (Array.isArray(entity[4])) {
    const rVal = entity[4][7];
    const rCnt = entity[4][8];
    if (typeof rVal === "number" && rVal > 0 && rVal <= 5) out.review = String(Number(rVal.toFixed(1)));
    if (typeof rCnt === "number" && rCnt >= 0) out.total_reviews = String(Math.floor(rCnt));
  }

  // Coordinates at entity[9] -> [null, null, lat, lng]
  if (Array.isArray(entity[9]) && typeof entity[9][2] === "number" && typeof entity[9][3] === "number") {
    out.latitude = String(entity[9][2]);
    out.longitude = String(entity[9][3]);
  }

  // Website at entity[7]
  if (Array.isArray(entity[7])) {
    for (const item of entity[7]) {
      if (typeof item === "string") {
        const w = edgeCleanExternalWebsite(item);
        if (w) { out.website = w; break; }
      }
    }
  }

  // Phone at entity[178] (nested array of phone strings)
  const scanPhoneDeep = (node, depth = 0) => {
    if (!node || depth > 5 || out.phone) return;
    if (typeof node === "string") {
      if (/^tel:/i.test(node) || /^\+?\d[\d\s\-().]{7,18}\d$/.test(node.trim())) {
        const p = edgeCleanPhone(node);
        if (p) out.phone = p;
      }
      return;
    }
    if (Array.isArray(node)) {
      for (const child of node.slice(0, 20)) scanPhoneDeep(child, depth + 1);
    }
  };
  if (entity[178]) scanPhoneDeep(entity[178], 0);
  if (!out.phone) {
    // Fallback scan for tel: URI anywhere in entity
    const scanTel = (node, depth = 0) => {
      if (!node || depth > 7 || out.phone) return;
      if (typeof node === "string" && /^tel:/i.test(node)) {
        const p = edgeCleanPhone(node);
        if (p) out.phone = p;
        return;
      }
      if (Array.isArray(node)) {
        for (const child of node.slice(0, 40)) scanTel(child, depth + 1);
      }
    };
    scanTel(entity, 0);
  }

  // Hero Photo at entity[37] or deep googleusercontent scan
  const scanPhoto = (node, depth = 0) => {
    if (!node || depth > 5 || out.photo_url) return;
    if (typeof node === "string" && /lh[0-9]\.googleusercontent\.com\/(?:p\/AF1Qip|gps-cs-s\/)/i.test(node)) {
      out.photo_url = node.startsWith("//") ? "https:" + node : node;
      return;
    }
    if (Array.isArray(node)) {
      for (const child of node.slice(0, 20)) scanPhoto(child, depth + 1);
    }
  };
  if (entity[37]) scanPhoto(entity[37], 0);
  if (!out.photo_url && entity[72]) scanPhoto(entity[72], 0);

  // Business Open/Closed status at entity[34]
  if (Array.isArray(entity[34])) {
    const stText = JSON.stringify(entity[34]).slice(0, 1200);
    if (/temporarily closed/i.test(stText)) out.status = "Temporarily Closed";
    else if (/permanently closed/i.test(stText)) out.status = "Permanently Closed";
    else if (/open/i.test(stText)) out.status = "Open";
    else if (/closed/i.test(stText)) out.status = "Closed";
  }

  if (!out.company_name && !out.address && !out.phone) return null;
  return out;
}

function edgeParseGoogleMapsPlaceHtml(html, placeId, finalUrl = "") {
  const rawHtml = String(html || "");
  const diag = {
    hasAppInitState: false,
    hasInnerProtobuf: false,
    hasOgTitle: false,
    ogTitle: "",
    ogDesc: "",
    parserUsed: "none"
  };

  // 1. Block / Consent / CAPTCHA detection
  if (
    /\/sorry\//i.test(finalUrl) ||
    /consent\.google\.com/i.test(finalUrl) ||
    /unusual traffic from your computer network|id=["']captcha-form["']|Before you continue to Google/i.test(rawHtml.slice(0, 120000))
  ) {
    return { ok: false, blocked: true, reason: "google_captcha_or_consent", diag };
  }

  // 2. Meta tags (always fast & reliable baseline)
  const ogTitle = edgeExtractMetaContent(rawHtml, "property", "og:title") || edgeExtractMetaContent(rawHtml, "itemprop", "name");
  const ogDesc = edgeExtractMetaContent(rawHtml, "property", "og:description") || edgeExtractMetaContent(rawHtml, "itemprop", "description");
  const ogImage = edgeExtractMetaContent(rawHtml, "property", "og:image") || edgeExtractMetaContent(rawHtml, "itemprop", "image");
  if (ogTitle) {
    diag.hasOgTitle = true;
    diag.ogTitle = ogTitle;
  }
  if (ogDesc) diag.ogDesc = ogDesc;

  let merged = {
    company_name: "",
    address: "",
    phone: "",
    website: "",
    categories: [],
    review: "",
    total_reviews: "",
    latitude: "",
    longitude: "",
    photo_url: "",
    status: "Unknown"
  };

  // Parse og:title ("Business Name · Full Address")
  if (ogTitle && !/^(google maps|google|search|maps)$/i.test(ogTitle)) {
    const cleanTitle = ogTitle.replace(/\s*[-|–]\s*Google Maps\s*$/i, "").trim();
    const dotParts = cleanTitle.split(/\s*·\s*/);
    merged.company_name = (dotParts[0] || "").trim();
    if (dotParts.length > 1) {
      merged.address = dotParts.slice(1).join(", ").trim();
    }
    diag.parserUsed = "og_meta";
  }
  if (ogDesc) {
    const descParts = ogDesc.split(/\s*·\s*/).map(s => s.trim()).filter(Boolean);
    const lastPart = descParts[descParts.length - 1] || "";
    if (lastPart && !/^[★☆\d.\s]+$/.test(lastPart) && lastPart.length <= 60) {
      merged.categories = [lastPart];
    }
  }
  if (ogImage && /googleusercontent\.com\/(?:p\/AF1Qip|gps-cs-s\/)/i.test(ogImage)) {
    merged.photo_url = ogImage;
  }

  // Extract coordinates from finalUrl (@lat,lng)
  const coordMatch = String(finalUrl || "").match(/@(-?\d+\.\d+),(-?\d+\.\d+)/);
  if (coordMatch) {
    merged.latitude = coordMatch[1];
    merged.longitude = coordMatch[2];
  }

  // 3. Parse APP_INITIALIZATION_STATE & unwrap inner ")]}'\n" protobuf JSON
  const appInit = edgeExtractBalancedJsonAfter(rawHtml, /APP_INITIALIZATION_STATE\s*=\s*/);
  if (appInit) {
    diag.hasAppInitState = true;
    const innerPayloads = [];
    const collectInner = (node, depth = 0) => {
      if (!node || depth > 5 || innerPayloads.length >= 6) return;
      if (typeof node === "string" && node.length > 80 && node.startsWith(")]}'")) {
        const cleaned = node.replace(/^\)\]\}'\s*\n?/, "");
        try {
          const parsed = JSON.parse(cleaned);
          innerPayloads.push(parsed);
        } catch (_) {}
        return;
      }
      if (Array.isArray(node)) {
        for (const item of node.slice(0, 60)) collectInner(item, depth + 1);
      }
    };
    collectInner(appInit, 0);

    for (const inner of innerPayloads) {
      diag.hasInnerProtobuf = true;
      // Google Maps single-place response places the main business entity at inner[6]
      let candidateEntity = null;
      if (Array.isArray(inner) && Array.isArray(inner[6]) && (typeof inner[6][11] === "string" || typeof inner[6][39] === "string")) {
        candidateEntity = inner[6];
      } else if (Array.isArray(inner)) {
        // Fallback: locate sub-array that contains our placeId or looks like a place entity
        const findEntity = (arr, depth = 0) => {
          if (!Array.isArray(arr) || depth > 4 || candidateEntity) return;
          if (arr.length > 20 && typeof arr[11] === "string" && arr[11].length >= 2 && (typeof arr[39] === "string" || typeof arr[18] === "string" || arr[78] === placeId)) {
            candidateEntity = arr;
            return;
          }
          for (const el of arr.slice(0, 30)) {
            if (Array.isArray(el)) findEntity(el, depth + 1);
          }
        };
        findEntity(inner, 0);
      }
      if (candidateEntity) {
        const ext = edgeExtractFromPlaceEntityArray(candidateEntity, placeId);
        if (ext) {
          if (ext.company_name) merged.company_name = ext.company_name;
          if (ext.address) merged.address = ext.address;
          if (ext.phone) merged.phone = ext.phone;
          if (ext.website) merged.website = ext.website;
          if (ext.categories && ext.categories.length) merged.categories = ext.categories;
          if (ext.review) merged.review = ext.review;
          if (ext.total_reviews) merged.total_reviews = ext.total_reviews;
          if (ext.latitude) merged.latitude = ext.latitude;
          if (ext.longitude) merged.longitude = ext.longitude;
          if (ext.photo_url) merged.photo_url = ext.photo_url;
          if (ext.status && ext.status !== "Unknown") merged.status = ext.status;
          diag.parserUsed = "app_init_protobuf";
          break;
        }
      }
    }
  }

  // 4. Fallback regex photo scan if still missing
  if (!merged.photo_url) {
    const pMatch = rawHtml.match(/https?:\/\/lh[0-9]\.googleusercontent\.com\/(?:p\/AF1Qip[A-Za-z0-9_\-]+|gps-cs-s\/[A-Za-z0-9_\-]+)(?:=[ws]\d+[^"'\s\\<>)]*)?/i);
    if (pMatch && pMatch[0]) merged.photo_url = pMatch[0];
  }

  const usable = Boolean(
    merged.company_name &&
    !/^(google maps|google|search|maps)$/i.test(merged.company_name) &&
    (merged.phone || merged.address || merged.website || merged.review || (merged.categories && merged.categories.length))
  );
  if (!usable) {
    return { ok: false, blocked: false, reason: "no_usable_place_details", diag };
  }

  const addrParts = edgeSplitAddressParts(merged.address);
  const catJoined = (merged.categories || []).join(", ");
  const mapLink = "https://www.google.com/maps/search/?api=1&query=%20&query_place_id=" + encodeURIComponent(placeId);

  return {
    ok: true,
    blocked: false,
    diag,
    data: {
      company_name: merged.company_name,
      phone: merged.phone,
      phone_number: merged.phone,
      address: addrParts.address,
      city: addrParts.city,
      state: addrParts.state,
      pincode: addrParts.pincode,
      website: merged.website,
      category: (merged.categories && merged.categories[0]) || "",
      categories: catJoined,
      review: merged.review,
      total_reviews: merged.total_reviews,
      latitude: merged.latitude,
      longitude: merged.longitude,
      photo_url: merged.photo_url,
      photo_url_large: merged.photo_url,
      status: merged.status,
      place_id: placeId,
      cid: placeId,
      map_link: mapLink,
      source: "cloudflare_edge_place_id"
    }
  };
}

async function edgeFetchGoogleMapsPlaceHtml(url, timeoutMs = 6500, maxBytes = 1200000) {
  const ac = new AbortController();
  const timer = setTimeout(() => ac.abort(), timeoutMs);
  try {
    const res = await fetch(url, {
      method: "GET",
      redirect: "follow",
      signal: ac.signal,
      headers: {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-IN,en;q=0.9",
        "Cookie": "CONSENT=YES+cb.20260101-01-p0.en+FX+111; SOCS=CAESHAgBEhJnd3NfMjAyNDAxMDEtMF9SQzIaAmVuIAEaBgiA_LyaBg"
      }
    });
    const finalUrl = res.url || url;
    if (res.status === 429 || res.status === 403 || res.status === 503) {
      return { ok: false, blocked: true, status: res.status, finalUrl, html: "" };
    }
    if (!res.ok) {
      return { ok: false, blocked: false, status: res.status, finalUrl, html: "" };
    }
    if (!res.body || typeof res.body.getReader !== "function") {
      const txt = await res.text();
      return { ok: true, blocked: false, status: res.status, finalUrl, html: txt.slice(0, maxBytes) };
    }
    const reader = res.body.getReader();
    const decoder = new TextDecoder("utf-8", { fatal: false });
    let out = "";
    let total = 0;
    while (total < maxBytes) {
      const { done, value } = await reader.read();
      if (done) break;
      if (value) {
        total += value.byteLength;
        out += decoder.decode(value, { stream: true });
        if (total >= maxBytes) {
          try { reader.cancel(); } catch (_) {}
          break;
        }
      }
    }
    out += decoder.decode();
    return { ok: true, blocked: false, status: res.status, finalUrl, html: out };
  } catch (e) {
    return { ok: false, blocked: false, status: 0, finalUrl: url, html: "", error: String((e && e.message) || e) };
  } finally {
    clearTimeout(timer);
  }
}

async function edgeFetchSinglePlaceId(rawPlaceId, env, ctx, options = {}) {
  const t0 = Date.now();
  const placeId = edgeNormalizePlaceIdInput(rawPlaceId);
  if (!placeId) {
    return { ok: false, blocked: false, reason: "invalid_place_id", latencyMs: Date.now() - t0 };
  }
  const skipCache = Boolean(options && options.nocache);
  const cacheKey = "pl_place_v1:" + placeId;

  // Layer 1: Edge RAM + PL_KV Shared Cache (30 days)
  if (!skipCache) {
    if (edgePlaceIdRamCache.has(placeId)) {
      return {
        ok: true,
        blocked: false,
        fromCache: true,
        cacheTier: "edge_ram",
        latencyMs: Date.now() - t0,
        data: edgePlaceIdRamCache.get(placeId)
      };
    }
    if (env && env.PL_KV) {
      try {
        const kvHit = await kvGetJson(env, cacheKey);
        if (kvHit && kvHit.company_name) {
          if (edgePlaceIdRamCache.size >= 1000) {
            const fk = edgePlaceIdRamCache.keys().next().value;
            if (fk) edgePlaceIdRamCache.delete(fk);
          }
          edgePlaceIdRamCache.set(placeId, kvHit);
          return {
            ok: true,
            blocked: false,
            fromCache: true,
            cacheTier: "pl_kv",
            latencyMs: Date.now() - t0,
            data: kvHit
          };
        }
      } catch (_) {}
    }
  }

  // Layer 2: Live Cloudflare Edge Fetch (Primary URL -> Fallback URL)
  const urlsToTry = [
    "https://www.google.com/maps/search/?api=1&query=%20&query_place_id=" + encodeURIComponent(placeId) + "&hl=en&gl=in",
    "https://www.google.com/maps/place/?q=place_id:" + encodeURIComponent(placeId) + "&hl=en&gl=in"
  ];

  let lastAttempt = null;
  for (let i = 0; i < urlsToTry.length; i++) {
    const f = await edgeFetchGoogleMapsPlaceHtml(urlsToTry[i], 6500, 1200000);
    if (f.blocked) {
      return {
        ok: false,
        blocked: true,
        httpStatus: f.status,
        finalUrl: f.finalUrl,
        htmlLength: (f.html || "").length,
        reason: "http_blocked_" + f.status,
        latencyMs: Date.now() - t0
      };
    }
    if (!f.ok || !f.html) {
      lastAttempt = { ok: false, blocked: false, httpStatus: f.status, finalUrl: f.finalUrl, htmlLength: 0, reason: f.error || ("http_" + f.status) };
      continue;
    }
    const parsed = edgeParseGoogleMapsPlaceHtml(f.html, placeId, f.finalUrl);
    if (parsed.blocked) {
      return {
        ok: false,
        blocked: true,
        httpStatus: f.status,
        finalUrl: f.finalUrl,
        htmlLength: f.html.length,
        reason: parsed.reason,
        diag: parsed.diag,
        latencyMs: Date.now() - t0
      };
    }
    if (parsed.ok && parsed.data) {
      // Save to RAM + PL_KV 30-day shared cache
      if (edgePlaceIdRamCache.size >= 1000) {
        const fk = edgePlaceIdRamCache.keys().next().value;
        if (fk) edgePlaceIdRamCache.delete(fk);
      }
      edgePlaceIdRamCache.set(placeId, parsed.data);
      if (env && env.PL_KV) {
        const putP = kvPutJson(env, cacheKey, parsed.data, EDGE_PLACE_TTL_SEC);
        if (ctx && typeof ctx.waitUntil === "function") ctx.waitUntil(putP);
      }
      return {
        ok: true,
        blocked: false,
        fromCache: false,
        httpStatus: f.status,
        finalUrl: f.finalUrl,
        htmlLength: f.html.length,
        diag: parsed.diag,
        latencyMs: Date.now() - t0,
        data: parsed.data
      };
    }
    lastAttempt = {
      ok: false,
      blocked: false,
      httpStatus: f.status,
      finalUrl: f.finalUrl,
      htmlLength: f.html.length,
      reason: parsed.reason,
      diag: parsed.diag
    };
  }

  return Object.assign({ ok: false, blocked: false, reason: "place_fetch_failed", latencyMs: Date.now() - t0 }, lastAttempt || {});
}

function renderPlaceIdTestHtml(placeId, res, cfColo, nocache) {
  const esc = (s) => String(s == null ? "" : s).replace(/[&<>"']/g, m => ({ "&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;" }[m]));
  const d = (res && res.data) || {};
  const bannerBg = res.ok ? "#064e3b" : (res.blocked ? "#7f1d1d" : "#7c2d12");
  const bannerBorder = res.ok ? "#10b981" : (res.blocked ? "#ef4444" : "#f59e0b");
  const statusText = res.ok
    ? (res.fromCache ? "⚡ Loaded from Shared Cache (" + (res.cacheTier || "PL_KV") + ")" : "✅ Live Cloudflare Edge Extraction Success!")
    : (res.blocked ? "🚫 Blocked / CAPTCHA by Google" : "⚠️ Extraction Incomplete (" + (res.reason || "unknown") + ")");
  const fieldRow = (k, v) => `<div style="display:flex;justify-content:space-between;gap:12px;padding:9px 0;border-bottom:1px solid rgba(255,255,255,0.08);font-size:13px;"><span style="color:#94a3b8;min-width:115px;">${esc(k)}</span><span style="color:#f8fafc;text-align:right;word-break:break-word;font-weight:600;">${esc(v || "—")}</span></div>`;

  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>PocketLeads PRO — PlaceID Turbo Live Test</title>
</head>
<body style="margin:0;background:#090d16;color:#f8fafc;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;padding:16px;">
  <div style="max-width:680px;margin:0 auto;">
    <form id="placeTest" method="GET" action="/test-placeid" style="background:#111827;border:1px solid rgba(255,255,255,0.12);border-radius:14px;padding:14px;margin-bottom:14px;">
      <input type="password" autocomplete="off" id="testCredential" required placeholder="Test credential">
      <script>
      document.getElementById('placeTest').onsubmit=async function(e){
        e.preventDefault();
        const field=document.getElementById('testCredential');
        const credential=field.value; field.value='';
        const result=await fetch('/test-placeid?'+new URLSearchParams(new FormData(this)),{headers:{'X-Edge-Secret':credential}});
        if(!result.ok){alert('Check test access and try again.');return;}
        const page=await result.text();
        document.open();document.write(page);document.close();
      };
      </script>
      <div style="font-size:13px;font-weight:800;color:#38bdf8;margin-bottom:8px;">⚡ PlaceID Turbo Edge Live Tester (Scrappa Alternate)</div>

      <div style="display:flex;gap:8px;flex-wrap:wrap;">
        <input name="id" value="${esc(placeId)}" placeholder="Paste Place ID or Google Maps URL..." style="flex:1;min-width:220px;background:#0f172a;color:#f8fafc;border:1px solid #334155;border-radius:10px;padding:10px 12px;font-size:13px;">
        <button type="submit" style="background:#10b981;color:#052e16;border:none;border-radius:10px;padding:10px 16px;font-weight:800;cursor:pointer;">🚀 Test Live</button>
      </div>
      <label style="display:inline-flex;align-items:center;gap:6px;margin-top:8px;font-size:12px;color:#cbd5e1;cursor:pointer;">
        <input type="checkbox" name="nocache" value="1" ${nocache ? "checked" : ""}> Bypass PL_KV Cache (Force Fresh Google Fetch)
      </label>
    </form>

    <div style="background:${bannerBg};border:1px solid ${bannerBorder};border-radius:14px;padding:16px;margin-bottom:14px;">
      <div style="font-size:18px;font-weight:800;">${esc(statusText)}</div>
      <div style="font-size:12px;opacity:.9;margin-top:6px;">
        Speed: <b>${esc(res.latencyMs)} ms</b> &bull; CF Server: <b>${esc(cfColo || "EDGE")}</b> &bull; HTTP: <b>${esc(res.httpStatus || (res.fromCache ? "CACHE" : "0"))}</b> &bull; HTML: <b>${esc(res.htmlLength ? Math.round(res.htmlLength / 1024) + " KB" : "0 KB")}</b>
      </div>
    </div>

    ${res.ok ? `
    <div style="background:#111827;border:1px solid rgba(255,255,255,0.1);border-radius:14px;padding:16px;margin-bottom:14px;">
      <div style="font-weight:800;font-size:15px;color:#34d399;margin-bottom:8px;">📋 Extracted Business Lead</div>
      ${d.photo_url ? `<img src="${esc(d.photo_url)}" alt="Business Photo" style="width:100%;max-height:190px;object-fit:cover;border-radius:10px;margin-bottom:10px;">` : ""}
      ${fieldRow("Company Name", d.company_name)}
      ${fieldRow("Phone", d.phone)}
      ${fieldRow("Address", d.address)}
      ${fieldRow("City / State / Pin", [d.city, d.state, d.pincode].filter(Boolean).join(", "))}
      ${fieldRow("Website", d.website)}
      ${fieldRow("Category", d.categories || d.category)}
      ${fieldRow("Rating & Reviews", d.review ? (d.review + " ★ (" + (d.total_reviews || "0") + " reviews)") : "")}
      ${fieldRow("Lat / Lng", d.latitude && d.longitude ? (d.latitude + ", " + d.longitude) : "")}
      ${fieldRow("Status", d.status)}
      ${fieldRow("Place ID", d.place_id)}
    </div>` : ""}

    <div style="background:#111827;border:1px solid rgba(255,255,255,0.1);border-radius:14px;padding:14px;">
      <div style="font-weight:800;font-size:13px;color:#fbbf24;margin-bottom:6px;">🔍 Technical Diagnostics</div>
      <pre style="margin:0;white-space:pre-wrap;word-break:break-word;font-size:11px;color:#cbd5e1;background:#0f172a;padding:10px;border-radius:8px;overflow:auto;">${esc(JSON.stringify({
        ok: res.ok,
        blocked: res.blocked,
        fromCache: Boolean(res.fromCache),
        reason: res.reason || null,
        httpStatus: res.httpStatus || null,
        latencyMs: res.latencyMs,
        cfColo: cfColo || null,
        diag: res.diag || null
      }, null, 2))}</pre>
    </div>
  </div>
</body>
</html>`;
}

async function promoteBetaToLiveEdge(env, triggeredBy = "super_admin", approvedBuild = "") {
  const ghToken = String((env && env.GITHUB_OTA_TOKEN) || "").trim();
  if (!ghToken || ghToken.length < 10) {
    return {
      ok: false,
      statusCode: 400,
      reason: "github_token_missing",
      message: "Cloudflare Worker Secrets me GITHUB_OTA_TOKEN add karein (GitHub Fine-Grained Token with Actions: Read & Write)."
    };
  }
  const ghRepo = String((env && env.GITHUB_OTA_REPO) || "sh491333-arch/pocketleads-ota").trim();
  const ghBranch = String((env && env.GITHUB_OTA_BRANCH) || "main").trim();

  const db=env.DB||env.PL_D1;
  if(!db)return {ok:false,statusCode:503,message:'Release tracking requires D1. Check setup.'};
  // 2. Pre-flight verify that ota-version-beta.json exists & has a valid SHA-256
  let betaMeta = null,liveCode14=0;
  try {
    const br = await asset283(env,'ota-version-beta.json',0);
    if (!br.ok) {
      return { ok: false, statusCode: 400, reason: "beta_manifest_missing", message: "Beta manifest nahi mila (HTTP " + br.status + "). Pehle GitHub par naya update upload karke Beta build complete hone dein." };
    }
    betaMeta = await br.json();
    if(!approvedBuild||approvedBuild!==betaMeta?.buildId)return {ok:false,statusCode:409,message:'Beta changed. Refresh and test this exact build before approving.'};
    if(!betaMeta?.qc?.scanPassed || !/^[a-f0-9]{64}$/.test(betaMeta.apkSha256||'') ||
       !/^[a-f0-9]{64}$/.test(betaMeta.adminSha256||'') || !/^\d+$/.test(betaMeta.betaRunId||'')){
      return {ok:false,statusCode:409,message:'Build and test a fresh signed Beta with both checked APKs before publishing.'};
    }
    const current=await asset283(env,'ota-version.json',0);
    if(!current.ok && current.status!==404)throw Error('Live status unavailable');
    const existing=current.ok?await current.json():null;
    liveCode14=Number(existing?.versionCode||0);
    if(existing && liveCode14>=Number(betaMeta.versionCode))
      return {ok:false,statusCode:409,message:'This version is already Live or superseded. Refresh the release panel.'};
    if (!betaMeta || !betaMeta.version || !betaMeta.sha256) {
      return { ok: false, statusCode: 400, reason: "beta_manifest_invalid", message: "Beta manifest incomplete hai (version ya SHA-256 missing). Promotion roka gaya." };
    }
  } catch (e) {
    return { ok: false, statusCode: 502, reason: "beta_fetch_failed", message: "Beta status check failed: " + String((e && e.message) || e) };
  }

  const promotionId=crypto.randomUUID();
  const record=JSON.stringify({id:promotionId,beta:approvedBuild,at:Date.now(),code:betaMeta.versionCode});
  // Atomically claim the job before dispatch. A repeat request follows the owner's existing run.
  const release=async()=>db.prepare("DELETE FROM pl_config WHERE k='release_active14' AND v=?").bind(record).run();
  try{
    const old=await db.prepare("SELECT v FROM pl_config WHERE k='release_active14'").first();
    if(old?.v){
      const prior=JSON.parse(old.v);
      const elapsed=Date.now()-prior.at;
      const state=elapsed>15000?await checkPromoteStatusEdge(env,prior.id):null;
      const terminal=state?.ok&&state.runStatus==='completed';
      const absent=elapsed>7200000&&state?.ok&&state.runStatus==='unknown'&&state.completeList;
      if(terminal&&prior.beta===approvedBuild&&(state.conclusion==='success'||state.published))
        return {ok:false,statusCode:409,message:'Release already published. Refresh Live status.'};
      if(terminal||absent||(state?.runStatus==="unknown"&&liveCode14>=prior.code&&prior.beta!==approvedBuild)){
        await db.prepare("DELETE FROM pl_config WHERE k='release_active14' AND v=?").bind(old.v).run();
      }
    }
    const claim=await db.prepare("INSERT OR IGNORE INTO pl_config(k,v) VALUES('release_active14',?)").bind(record).run();
    if(claim.meta?.changes!==1){
      const active=JSON.parse((await db.prepare("SELECT v FROM pl_config WHERE k='release_active14'").first()).v);
      if(active.beta!==approvedBuild)return {ok:false,statusCode:409,message:'Another release is in progress. Check GitHub Actions.'};
      return {ok:true,status:'ok',statusCode:200,reused:true,promotionId:active.id,betaBuildId:active.beta,
        promotedVersion:betaMeta.version,message:'Following the existing publish job.'};
    }
    // A queued hint cannot be sent until the exact approved manifest is Live.
    if(!await queueRelease13(env,betaMeta))throw Error('Release queue unavailable');
  }catch(error){
    await release().catch(()=>{});
    return {ok:false,statusCode:503,message:'Could not reserve the release in D1. Check setup.'};
  }
  // 3. Dispatch GitHub Actions workflow_dispatch (promote_beta_to_live = true -> LIVE!)
  try {
    const apiUrl = "https://api.github.com/repos/" + ghRepo + "/actions/workflows/main.yml/dispatches";
    const ghRes = await fetch(apiUrl, {
      method: "POST",
      headers: {
        "Authorization": "Bearer " + ghToken,
        "Accept": "application/vnd.github+json",
        "Content-Type": "application/json",
        "User-Agent": "PocketLeads-Edge-Worker/10.26.08",
        "X-GitHub-Api-Version": "2022-11-28"
      },
      body: JSON.stringify({
        ref: ghBranch,
        inputs: {
          promotion_id: promotionId, approved_beta: betaMeta.buildId,
          ota_channel: "live",
          promote_beta_to_live: "true",
          strict_signing: "true"
        }
      })
    });
    if (ghRes.status === 204 || ghRes.ok) {
      const nowMs = Date.now();
      const rec = {
        promotionId, promotedVersion: String(betaMeta.version),
        betaBuildId: String(betaMeta.buildId || ""),
        betaSha256Short: String(betaMeta.sha256 || "").slice(0, 14),
        triggeredBy,
        triggeredAt: new Date(nowMs).toISOString(),
        workflowUrl: "https://github.com/" + ghRepo + "/actions"
      };
      if (env && env.PL_KV) {
        try {

          await kvPutJson(env, "ota_last_promote_v1", rec, 30 * 86400);
        } catch (_) {}
      }
      rec.pushQueued=true;
      return Object.assign({
        ok: true,
        statusCode: 200,
        status: "ok",
        message: "1-Click Live Promotion started for v" + betaMeta.version + "! Waiting for GitHub to confirm publication."
      }, rec);
    }
    if(ghRes.status>=400&&ghRes.status<500&&ghRes.status!==408){
      await release().catch(()=>{});
    }
    const errTxt = await ghRes.text().catch(() => "");
    return {
      ok: false,
      statusCode: ghRes.status || 502,
      reason: "github_dispatch_failed",
      message: "GitHub API error (HTTP " + ghRes.status + "): " + errTxt.slice(0, 180)
    };
  } catch (e) {
    return {
      ok: false,
      statusCode: 502,
      reason: "github_network_error",
      message: "GitHub se connect nahi ho paya: " + String((e && e.message) || e)
    };
  }
}


// v10.26.08: Live GitHub Actions Workflow Status Checker for 1-Click Beta -> Live Progress
async function checkPromoteStatusEdge(env, id) {
  const ghToken = String((env && env.GITHUB_OTA_TOKEN) || "").trim();
  const ghRepo = String((env && env.GITHUB_OTA_REPO) || "sh491333-arch/pocketleads-ota").trim();
  if (!ghToken || ghToken.length < 10) {
    return { ok: false, status: "error", message: "GITHUB_OTA_TOKEN missing" };
  }
  try {
    id=id || (env.PL_KV && (await kvGetJson(env,'ota_last_promote_v1'))?.promotionId);
    if(!/^[a-f0-9-]{36}$/.test(id||''))return {ok:true,status:'ok',runStatus:'unknown'};
    const url = "https://api.github.com/repos/" + ghRepo + "/actions/workflows/main.yml/runs?event=workflow_dispatch&per_page=30";
    const r = await fetch(url, {
      headers: {
        "Authorization": "Bearer " + ghToken,
        "Accept": "application/vnd.github+json",
        "User-Agent": "PocketLeads-Edge-Worker/10.26.08",
        "X-GitHub-Api-Version": "2022-11-28"
      }
    });
    if (!r.ok) return { ok: false, status: "error", message: "GitHub HTTP " + r.status };
    const j = await r.json();
    const run = (j && Array.isArray(j.workflow_runs) && j.workflow_runs.find(row=>row.display_title==='Live '+id))||null;
    if (!run) return { ok: true, status: "ok", runStatus: "unknown", completeList: Array.isArray(j.workflow_runs)&&j.workflow_runs.length<30, conclusion: null };
    if (run.status === "completed" && run.conclusion === "success") {
      edgeOtaMetaCacheByChannel.live = { data: null, expiresAt: 0 };
      try { if (env && env.PL_KV) await env.PL_KV.delete("ota_meta_live_v1"); } catch (_) {}
    }
    return {
      ok: true,
      status: "ok",
      ...(await (async()=>{
        if(run.status!=='completed'||run.conclusion==='success')return {};
        const jobs=await fetch('https://api.github.com/repos/'+ghRepo+'/actions/runs/'+run.id+'/jobs',{headers:{Authorization:'Bearer '+ghToken,'User-Agent':'PocketLeads-Edge'}}).then(r=>r.ok?r.json():null).catch(()=>null);
        const android=jobs?.jobs?.find(job=>job.name==='build-apk');
        return {published:android?.steps?.some(step=>step.name.startsWith('Publish OTA Update')&&step.conclusion==='success')===true,failedStep:[android].find(job=>job?.conclusion==='failure')?.steps?.find(step=>step.conclusion==='failure')?.name||''};
      })()),
      runId: run.id,
      runNumber: run.run_number,
      runStatus: String(run.status || ""),
      conclusion: run.conclusion || null,
      createdAt: run.created_at || "",
      updatedAt: run.updated_at || "",
      htmlUrl: run.html_url || ("https://github.com/" + ghRepo + "/actions")
    };
  } catch (e) {
    return { ok: false, status: "error", message: String((e && e.message) || e) };
  }
}

function renderHealthDashboardHtml(r) {
  const esc = (s) => String(s == null ? "" : s).replace(/[&<>"']/g, m => ({ "&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;" }[m]));
  const badge = (ok, yesTxt = "OK", noTxt = "OFF") => ok
    ? `<span style="background:#065f46;color:#6ee7b7;padding:3px 10px;border-radius:999px;font-size:12px;font-weight:700;">✅ ${esc(yesTxt)}</span>`
    : `<span style="background:#7f1d1d;color:#fca5a5;padding:3px 10px;border-radius:999px;font-size:12px;font-weight:700;">❌ ${esc(noTxt)}</span>`;
  const optBadge = (ok) => ok
    ? `<span style="background:#065f46;color:#6ee7b7;padding:3px 10px;border-radius:999px;font-size:12px;font-weight:700;">✅ ON</span>`
    : `<span style="background:#334155;color:#cbd5e1;padding:3px 10px;border-radius:999px;font-size:12px;font-weight:700;">⚪ Optional</span>`;
  const row = (label, rightHtml) => `<div style="display:flex;justify-content:space-between;align-items:center;padding:10px 0;border-bottom:1px solid rgba(255,255,255,0.08);gap:10px;"><span style="color:#e2e8f0;font-size:14px;">${esc(label)}</span>${rightHtml}</div>`;
  const topOk = r.overall === "ALL_SYSTEMS_OK";

  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>PocketLeads PRO — System Health</title>
</head>
<body style="margin:0;background:#090d16;color:#f8fafc;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;padding:18px;">
  <div style="max-width:640px;margin:0 auto;">
    <div style="background:${topOk ? '#064e3b' : '#7c2d12'};border:1px solid ${topOk ? '#10b981' : '#f59e0b'};border-radius:16px;padding:18px;margin-bottom:16px;display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:10px;">
      <div>
        <div style="font-size:12px;opacity:.85;letter-spacing:.5px;">POCKETLEADS PRO v${esc(r.version)}</div>
        <div style="font-size:20px;font-weight:800;margin-top:4px;">${topOk ? '✅ All Core Systems Healthy' : '⚠️ Attention Needed'}</div>
        <div style="font-size:12px;opacity:.8;margin-top:4px;">Checked: ${esc(r.timestamp)}</div>
      </div>
      <button onclick="location.reload()" style="background:#f8fafc;color:#0f172a;border:none;border-radius:10px;padding:10px 16px;font-weight:700;cursor:pointer;">🔄 Refresh</button>
    </div>

    <div style="background:#111827;border:1px solid rgba(255,255,255,0.1);border-radius:14px;padding:16px;margin-bottom:14px;">
      <div style="font-weight:800;font-size:15px;color:#38bdf8;margin-bottom:6px;">1. Cloudflare Worker & Secrets</div>
      ${row("PL_KV binding", badge(r.bindings.PL_KV, "Connected", "Not Bound"))}
      ${row("CF_EDGE_SECRET", badge(r.bindings.CF_EDGE_SECRET, "Active", "Missing"))}
      ${row("FCM Phone Push (Firebase)", optBadge(r.bindings.FCM_SERVICE_ACCOUNT_JSON))}
      ${row("Resend key configured", optBadge(r.bindings.RESEND_CONFIGURED))}
      ${row("Online checkout configured", optBadge(r.bindings.RAZORPAY_CHECKOUT))}
      ${row("Razorpay Auto-Webhook", optBadge(r.bindings.RAZORPAY_WEBHOOK_SECRET))}
      ${row("Cloudflare D1 Database", optBadge(r.bindings.DB_D1))}
      ${row("Super Admin 6-Digit PIN", optBadge(r.bindings.SUPER_ADMIN_PIN_SET))}
    </div>

    <div style="background:#111827;border:1px solid rgba(255,255,255,0.1);border-radius:14px;padding:16px;margin-bottom:14px;">
      <div style="font-weight:800;font-size:15px;color:#a78bfa;margin-bottom:6px;">2. Google Apps Script ↔ Cloudflare Live Link</div>
      ${row("Secret Match & Sheet Ping", badge(r.appsScript.ok, r.appsScript.latencyMs + " ms", "Failed"))}
      <div style="font-size:12px;color:#94a3b8;margin-top:8px;">${esc(r.appsScript.detail)}</div>
    </div>

    <div style="background:#111827;border:1px solid rgba(255,255,255,0.1);border-radius:14px;padding:16px;">
      <div style="font-weight:800;font-size:15px;color:#fbbf24;margin-bottom:6px;">3. GitHub OTA Release Status</div>
      ${row("Live OTA (ota-version.json)", badge(r.githubLive.ok, "v" + (r.githubLive.version || "?"), "Error"))}
      ${r.githubLive.ok ? `<div style="font-size:12px;color:#94a3b8;margin:4px 0 8px;">Size: ${r.githubLive.sizeKb} KB &bull; SHA-256: ${esc(r.githubLive.sha256Short)}...</div>` : ''}
      ${row("Beta OTA (ota-version-beta.json)", r.githubBeta.ok ? badge(true, "v" + r.githubBeta.version, "OFF") : optBadge(false))}
      ${r.lastLivePushIst ? `<div style="font-size:12px;color:#34d399;margin:8px 0 4px;">🕒 Last Live Push: <b>${esc(r.lastLivePushIst)}</b></div>` : ""}
      ${row("1-Click Promote Token (GitHub)", optBadge(r.bindings.GITHUB_OTA_TOKEN))}
    </div>

    <div style="background:#111827;border:1px solid rgba(16,185,129,0.35);border-radius:14px;padding:16px;margin-top:14px;">
      <div style="font-weight:800;font-size:15px;color:#34d399;margin-bottom:6px;">4. Emergency 1-Click Release Control (Browser Backup)</div>
      <div style="font-size:12px;color:#94a3b8;margin-bottom:12px;">Agar kabhi APK open ya login na ho, to seedha yahan se 1 click me tested Beta ko sab customers ke liye LIVE kar sakte ho.</div>
      <div style="display:flex;align-items:center;gap:10px;flex-wrap:wrap;">
        <button id="emPromoteBtn" onclick="promoteBetaEmergency()" ${(!r.bindings.GITHUB_OTA_TOKEN || !r.githubBeta.ok) ? 'disabled style="background:#334155;color:#94a3b8;border:none;border-radius:10px;padding:11px 16px;font-weight:700;cursor:not-allowed;"' : 'style="background:#10b981;color:#052e16;border:none;border-radius:10px;padding:11px 16px;font-weight:800;cursor:pointer;"'}>🚀 Push Beta (v${esc(r.githubBeta.version || '?')}) → Live (1-Click)</button>
        <a href="https://github.com/sh491333-arch/pocketleads-ota/actions" target="_blank" rel="noopener" style="color:#38bdf8;font-size:12px;font-weight:600;text-decoration:none;">Open GitHub Actions ↗</a>
      </div>
      <input id="releaseCredential" type="password" autocomplete="off" placeholder="Release secret for this action only">
      <div id="emPromoteMsg" style="font-size:12px;color:#cbd5e1;margin-top:10px;"></div>
    </div>
  </div>
  <script>
    async function promoteBetaEmergency() {
      const btn = document.getElementById('emPromoteBtn');
      const msg = document.getElementById('emPromoteMsg');
      if (!confirm('Confirm: Tested Beta v${esc(r.githubBeta.version || "?")} ko sab LIVE customers ke liye publish karein?')) return;
      const input=document.getElementById('releaseCredential');
      const credential=input.value.trim();input.value='';
      if(!credential){msg.textContent='Enter the release secret first.';return;}
      btn.disabled = true;
      btn.textContent = '⏳ Starting Live Promotion...';
      msg.style.color = '#fbbf24';
      msg.textContent = 'GitHub ko 1-Click Live Promote command bhej rahe hain...';
      try {
        const res = await fetch('/health-ui/promote-beta', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', 'X-Approved-Build': ${JSON.stringify(String(r.githubBeta.buildId||'').replace(/[^a-z0-9.-]/gi,''))}, 'X-Edge-Secret': credential }
        });
        const j = await res.json();
        if (j && (j.ok || j.status === 'ok')) {
          msg.style.color = '#34d399';
          msg.textContent = '✅ ' + (j.message || 'Live promotion started! 2-3 min me sab customers ko mil jayega.');
          btn.textContent = '✅ Promotion Triggered!';
        } else {
          msg.style.color = '#f87171';
          msg.textContent = '❌ ' + ((j && j.message) || 'Promotion failed');
          btn.disabled = false;
          btn.textContent = '🚀 Retry Push Beta → Live';
        }
      } catch (e) {
        msg.style.color = '#f87171';
        msg.textContent = '❌ Network error: ' + (e && e.message ? e.message : e);
        btn.disabled = false;
        btn.textContent = '🚀 Retry Push Beta → Live';
      }
    }
  </script>
</body>
</html>`;
}

// v10.26.00 SC-02: Optional 6-digit Admin PIN check for high-risk Super Admin mutations
const HIGH_RISK_ADMIN_ACTIONS = new Set(["superadminsetuppause","superadminsetupinstall","superadminsetupresume","superadminscaleupdate",
  "superadminimpersonate",
  "superadmingrantpartnerslots",
  "superadminupdatecredits",
  "superadminresendwelcome","superadmincreateuser","superadminbandevice","superadminupdateuser",
  "superadminrevokealltokens",
  "superadminpromotebetatolive"
]);

async function checkAdminTokenNotRevokedEdge(env, payload) {
  if (!env || !env.PL_KV || !payload) return true;
  try {
    const raw = await env.PL_KV.get("sa_revoked_before");
    if (!raw) return true;
    const revokedBefore = Number(raw) || 0;
    if (revokedBefore > 0 && Number(payload.iat || 0) < revokedBefore) return false;
  } catch (_) {}
  return true;
}

const ALL_COADMIN_PERMS = [
  "users", "edit_credits", "delete_user", "impersonate", "partners", "create",
  "orders", "tickets", "phonepush", "inappnotif", "broadcast",
  "overview", "errors", "reports", "promote_ota"
];

const COADMIN_ACTION_PERM_MAP = {
  superadminupdateuser: "edit_credits",
  superadminupdatecredits: "edit_credits",
  superadminbulkbonus: "edit_credits",
  superadminresetdevicelock: "edit_credits",
  superadminsetdeviceslots: "edit_credits",
  superadmindeleteuser: "delete_user",
  superadminbandevice: "delete_user",
  superadminimpersonate: "impersonate",
  superadmingrantpartnerslots: "partners",
  superadmincreateuser: "create",
  superadminapproveorder: "orders",
  superadminlisttickets: "tickets",
  superadminreplyticket: "tickets",
  superadminsendphonepush: "phonepush",
  superadminlistphonepushes: "phonepush",
  superadminmanagephonepush: "phonepush",
  superadminsendnotification: "inappnotif",
  superadminlistnotifications: "inappnotif",
  superadminmanagenotification: "inappnotif",
  superadminpublishbroadcast: "broadcast",
  superadminclearbroadcast: "broadcast",
  superadmintogglebroadcast: "broadcast",
  superadminerrorlogs: "errors",
  superadminsystemhealth: "reports", superadminprobes:"reports",
  superadmincheckpromotestatus: "promote_ota",
  superadmingetauditlog: "reports",
  superadmingetalerts: "reports",
  superadminpromotebetatolive: "promote_ota",
  superadminsetotamode: "promote_ota",
  superadminotareport: "promote_ota",
  superadminmanageedgeconfig: "promote_ota"
};

// v10.26.10: Enterprise Edge Config, Option B Strict Device Lock (1 Mobile + 1 PC), Audit Trail & Smart Alerts
const edgeDevLockCache = new Map();
let edgeAppConfigCache = { data: null, expiresAt: 0 };
let edgeBannedCache = { data: null, expiresAt: 0 };

const DEFAULT_EDGE_APP_CONFIG = {
  maintenanceMode: false,
  maintenanceMessage: "PocketLeads PRO is under quick scheduled maintenance. We will be back shortly!",
  killSwitches: {
    signups: true,
    freeTrial: true,
    enrichment: true,
    payments: true
  },
  appSettings: {
    freeTrialCredits: 50,
    supportWhatsApp: "91owner",
    minVersionCode: 200,
    forceUpdate: false
  },
  alertSettings: {
    onCriticalError: true,
    onNewOrder: true,
    onNewTicket: true,
    onQuota80: true
  }
};

async function getEdgeAppConfigV1(env) {
  const now = Date.now();
  if (edgeAppConfigCache.data && edgeAppConfigCache.expiresAt > now) return edgeAppConfigCache.data;
  let saved = null;
  if (env && env.PL_KV) {
    try { saved = await kvGetJson(env, "edge_app_config_v1"); } catch (_) {}
  }
  const merged = {
    maintenanceMode: !!(saved && saved.maintenanceMode),
    maintenanceMessage: String((saved && saved.maintenanceMessage) || DEFAULT_EDGE_APP_CONFIG.maintenanceMessage).slice(0, 240),
    killSwitches: Object.assign({}, DEFAULT_EDGE_APP_CONFIG.killSwitches, (saved && saved.killSwitches) || {}),
    appSettings: Object.assign({}, DEFAULT_EDGE_APP_CONFIG.appSettings, (saved && saved.appSettings) || {}),
    alertSettings: Object.assign({}, DEFAULT_EDGE_APP_CONFIG.alertSettings, (saved && saved.alertSettings) || {})
  };
  edgeAppConfigCache = { data: merged, expiresAt: now + 30000 };
  return merged;
}

async function updateBanLinks(env,reg,p10,unban){
          const devRec = await getDeviceLockRecordEdge(env, p10);
          const knownIds = [].concat(devRec.mobile || [], devRec.pc || []).map(x => x && x.deviceId).filter(Boolean);
          if (unban) {
            reg.phones = reg.phones.filter(x => x !== p10);
            const remove=reg.links[p10]||knownIds;
            delete reg.links[p10];
            reg.devices=reg.devices.filter(x=>!remove.includes(x)||Object.values(reg.links).some(ids=>ids.includes(x)));
          } else {
            reg.links[p10]=[...new Set([...(reg.links[p10]||[]),...knownIds])];
            if (!reg.phones.includes(p10)) reg.phones.push(p10);
            knownIds.forEach(id => { if (!reg.devices.includes(id)) reg.devices.push(id); });
          }
  return knownIds;
}
async function getBannedRegistryEdge(env) {
  const now = Date.now();
  if (edgeBannedCache.data && edgeBannedCache.expiresAt > now) return edgeBannedCache.data;
  let saved = null;
  if (env && env.PL_KV) {
    try { saved = await kvGetJson(env, "banned_devices_v1"); } catch (_) {}
  }
  const out = {
    phones: Array.isArray(saved && saved.phones) ? saved.phones : [],
    devices: Array.isArray(saved && saved.devices) ? saved.devices : [], links:saved?.links||{}
  };
  edgeBannedCache = { data: out, expiresAt: now + 20000 };
  return out;
}

async function getDeviceLockRecordEdge(env, phone10) {
  const clean = normalizeIndianPhone10Edge(phone10);
  if (!clean) return null;
  const now = Date.now();
  if(scaleOn(env)){
    const row=await stmt(env.DB,'SELECT doc,rev FROM pl_devices WHERE k=?',clean).first();
    if(row)return {...JSON.parse(row.doc),__rev:row.rev};
  }
  const cached = scaleOn(env)?null:edgeDevLockCache.get(clean);
  if (cached && cached.expiresAt > now) return cached.data;
  let rec = null;
  if (env && env.PL_KV) {
    if(scaleOn(env))rec=await env.PL_KV.get('dev_lock_'+clean,'json');
    else try { rec = await kvGetJson(env, "dev_lock_" + clean); } catch (_) {}
  }
  const normalized = rec && typeof rec === "object" ? rec : {
    mode: "1m_1pc",
    maxMobile: 1,
    maxPc: 1,
    mobile: [],
    pc: [],
    switchesMonth: new Date().toISOString().slice(0, 7),
    switchCount: 0
  };
  if (!Array.isArray(normalized.mobile)) normalized.mobile = normalized.mobile ? [normalized.mobile] : [];
  if (!Array.isArray(normalized.pc)) normalized.pc = normalized.pc ? [normalized.pc] : [];
  if(scaleOn(env)&&rec){
    await stmt(env.DB,'INSERT OR IGNORE INTO pl_devices(k,rev,doc) VALUES(?,1,?)',clean,JSON.stringify(normalized)).run();
    const saved=await stmt(env.DB,'SELECT doc,rev FROM pl_devices WHERE k=?',clean).first();
    if(!saved)throw Error('Session changed. Sign in again.');
    return {...JSON.parse(saved.doc),__rev:saved.rev};
  }
  edgeDevLockCache.set(clean, { data: normalized, expiresAt: now + 15000 });
  return normalized;
}

// The opaque grant delegates access to one live account, device and edition.
// A signature is not a balance snapshot. Check revocation and current D1 state on use.
async function grant18(env,phone,dev,edition,nonce){
  const secret=getConfiguredEdgeSecret(env);
  if(!secret)throw Error("Missing session signing secret");
  const tag=await hmacSha256Base64UrlEdge(secret,JSON.stringify(['pl.grant.18',phone,dev,edition,nonce]));
  return 'st_18.'+nonce+'.'+tag;
}
async function valid18(env,phone,dev,token,lock){
  const entry=sessionEntry15(lock,dev,token);
  if(!entry)return false;
  if(!String(token).startsWith('st_18.'))return env.PL_REQUIRE_SIGNED_SESSIONS!=='1';
  const nonce=token.split('.')[1];
  return !!nonce && timingSafeEqualEdge(token,await grant18(env,phone,dev,entry.edition||'',nonce));
}
function active18(a,env){
  if(!a?.enabled)return false;
  const p=JSON.parse(a.profile||'{}');
  if(/^(inactive|expired|disabled|banned|deleted)$/i.test(p.status||''))return false;
  if(!p.expiry||/^unlimited$/i.test(p.expiry))return true;
  if(!/^\d{4}-\d\d-\d\d$/.test(p.expiry))return false;
  const today=new Intl.DateTimeFormat('sv-SE',{timeZone:env.PL_LICENCE_TIMEZONE||'Asia/Kolkata',year:'numeric',month:'2-digit',day:'2-digit'}).format(new Date());
  return today<=p.expiry;
}
const lanes18={scrappa:'q18a',serper:'q18b',numberchecker:'q18c'};
// Distinguish alternatives without returning the Sheet row or provider key ID.
async function public18(o,env){
  if(!o||typeof o!=='object')return o;
  if(Array.isArray(o)){for(const row of o)await public18(row,env);return o;}
  for(const key of Object.keys(o)){
    if(/^(debugTrace|diagnostics|backend|workerVersion|apiSheetName|apiRow|upstreamError|apiId|apiKey|apiToken|poolSize|usageLimit|usageCount|providerHint|providerLabel|stack|providerContract|edgeSecret|adminToken)$/i.test(key)){delete o[key];continue;}
    if(/^(keyRow|apiKeyRow|searchKeyRow)$/i.test(key)){o[key]=Number(o[key])>0?1+parseInt((await hmacSha256HexEdge(getConfiguredEdgeSecret(env),'route18|'+o[key])).slice(0,7),16):0;continue;}
    if(key==='providerPriority'&&Array.isArray(o[key])){o[key]=o[key].map(x=>lanes18[x]||x);continue;}
    if(/^(provider|apiProvider|providerMode|engine|operation|message|reason|errorCode|source|primaryProvider|searchProvider)$/i.test(key)&&typeof o[key]==='string')
      o[key]=o[key].replace(/scrappa|serper|numberchecker/gi,m=>lanes18[m.toLowerCase()]);
    else if(typeof o[key]==='object'&& !/^(items|results|leads|places|tickets|notifications|reviews|entries19|skipped19)$/.test(key))await public18(o[key],env);
  }
  return o;
}

async function registerStrictDeviceSessionEdge(env, phone10, deviceId, deviceType, deviceLabel, flavor, signed19=false) {
  const clean = normalizeIndianPhone10Edge(phone10);
  if (!clean || !deviceId) return { ok: true, sessionToken: "" };
  const banned = await getBannedRegistryEdge(env);
  if (banned.phones.includes(clean) || banned.devices.includes(deviceId)) {
    return { ok: false, reason: "account_banned", message: "This account or device has been suspended by Admin." };
  }
  const rec = await getDeviceLockRecordEdge(env, clean);
  const dType = (String(deviceType || "").toLowerCase() === "mobile") ? "mobile" : "pc";
  const curMonth = new Date().toISOString().slice(0, 7);
  if (rec.switchesMonth !== curMonth) {
    rec.switchesMonth = curMonth;
    rec.switchCount = 0;
  }
  const arr = dType === "mobile" ? rec.mobile : rec.pc;
  const maxSlots = dType === "mobile" ? Math.max(1, Number(rec.maxMobile || 1)) : Math.max(1, Number(rec.maxPc || 1));
  const alreadyKnown = arr.some(x => x && x.deviceId === deviceId);
  if (!alreadyKnown && arr.length >= maxSlots) {
    const saPhone = getSuperAdminPhoneEdge(env);
    if (clean !== saPhone && Number(rec.switchCount || 0) >= 3) {
      return {
        ok: false,
        reason: "device_switch_limit_reached",
        message: "Monthly device switch limit (3) reached. Please contact Support / Admin to reset your device lock."
      };
    }
    rec.switchCount = Number(rec.switchCount || 0) + 1;
  }
  const randBytes = new Uint8Array(12);
  crypto.getRandomValues(randBytes);
  const nonce18=(signed19?'b19-':'')+Array.from(randBytes).map(b => b.toString(16).padStart(2,"0")).join("");
  const sessTok=await grant18(env,clean,deviceId,dType==='mobile'&&['admin','customer'].includes(flavor)?flavor:'',nonce18);
  const nextEntry = {
    deviceId: String(deviceId).slice(0, 80),
    label: String(deviceLabel || (dType === "mobile" ? "Android Phone" : "Desktop / PC")).slice(0, 40),
    sessionToken: sessTok,
    at: new Date().toISOString()
  };
  // One hardware slot. Edition is only a token namespace, never authorization.
  if(dType==='mobile' && ['admin','customer'].includes(flavor)){
    nextEntry.edition=flavor;
    const prev=arr.find(x=>x?.deviceId===deviceId);
    const other=flavor==='admin'?'customer':'admin';
    if(prev?.edition===other)nextEntry.sibling={edition:other,sessionToken:prev.sessionToken,at:prev.at};
    else if(prev?.sibling?.edition===other)nextEntry.sibling=prev.sibling;
  }
  let nextArr = arr.filter(x => x && x.deviceId !== deviceId);
  nextArr.unshift(nextEntry);
  if (nextArr.length > maxSlots) nextArr = nextArr.slice(0, maxSlots);
  if (rec.mode === "1_strict") {
    if (dType === "mobile") { rec.mobile = nextArr.slice(0, 1); rec.pc = []; }
    else { rec.pc = nextArr.slice(0, 1); rec.mobile = []; }
  } else {
    if (dType === "mobile") rec.mobile = nextArr;
    else rec.pc = nextArr;
  }
  rec.lastSeenAt = new Date().toISOString();
  if(scaleOn(env)){
    await scaleLockWrite(env,clean,rec);
    return {ok:true,sessionToken:sessTok,deviceLock:rec};
  }
  edgeDevLockCache.set(clean, { data: rec, expiresAt: Date.now() + 15000 });
  if (env && env.PL_KV) {
    await kvPutJson(env, "dev_lock_" + clean, rec, 180 * 86400);
  }
  return { ok: true, sessionToken: sessTok, deviceLock: rec };
}

async function verifyStrictSessionEdge(env, phone10, deviceId, sessionToken) {
  const clean = normalizeIndianPhone10Edge(phone10);
  if (!clean) return {ok:false,reason:'missing_account'};
  const banned = await getBannedRegistryEdge(env);
  if (banned.phones.includes(clean) || (deviceId && banned.devices.includes(deviceId))) {
    return { ok: false, reason: "account_banned", message: "Account or device has been blocked by Admin." };
  }
  const rec = await getDeviceLockRecordEdge(env, clean);
  if (!rec) return {ok:false,reason:'session_missing'};
  const all = [].concat(rec.mobile || [], rec.pc || []);
  if (!all.length) return {ok:false,reason:'session_missing'};
  if (!sessionToken) {
    return { ok: false, reason: "session_token_required", message: "Active session token required. Please login again." };
  }
  const matched = await valid18(env,clean,deviceId,sessionToken,rec);
  if (!matched) {
    return { ok: false, reason: "session_kicked", message: "Logged in on another device or reset by Admin. Please login again." };
  }
  return { ok: true };
}

async function recordAdminAuditEdge(env, actorPhone, actorRole, actionName, detail) {
  if (!env || !env.PL_KV) return;
  try {
    let logs = await kvGetJson(env, "sa_audit_log_v1");
    if (!Array.isArray(logs)) logs = [];
    logs.unshift({
      at: new Date().toISOString(),
      actor: String(actorPhone || ""),
      role: String(actorRole || "Admin"),
      action: String(actionName || ""),
      detail: String(detail || "").slice(0, 180)
    });
    if (logs.length > 100) logs = logs.slice(0, 100);
    await kvPutJson(env, "sa_audit_log_v1", logs, 90 * 86400);
  } catch (_) {}
}



function sanitizeCoAdminPermsEdge(rawPerms) {
  let arr = [];
  if (Array.isArray(rawPerms)) {
    arr = rawPerms;
  } else if (typeof rawPerms === "string" && rawPerms.trim()) {
    try {
      const parsed = JSON.parse(rawPerms);
      arr = Array.isArray(parsed) ? parsed : rawPerms.split(",");
    } catch (_) {
      arr = rawPerms.split(",");
    }
  }
  const set = new Set();
  for (const p of arr) {
    const k = String(p || "").trim().toLowerCase();
    if (ALL_COADMIN_PERMS.includes(k)) set.add(k);
  }
  return Array.from(set);
}

async function getCoAdminsEdge(env) {
  if (!env || !env.PL_KV) return [];
  try {
    const list = await kvGetJson(env, "co_admins_v1");
    if (!Array.isArray(list)) return [];
    return list.filter(x => x && x.phone10).map(x => ({
      phone10: normalizeIndianPhone10Edge(x.phone10),
      name: String(x.name || "Co-Admin").slice(0, 40),
      permissions: Array.isArray(x.permissions) ? sanitizeCoAdminPermsEdge(x.permissions) : ["reports", "tickets", "errors"],
      addedAt: x.addedAt || "",
      updatedAt: x.updatedAt || x.addedAt || ""
    }));
  } catch (_) {
    return [];
  }
}

async function getCoAdminRecordEdge(env, phone10) {
  const clean = normalizeIndianPhone10Edge(phone10);
  if (!clean) return null;
  const list = await getCoAdminsEdge(env);
  return list.find(x => normalizeIndianPhone10Edge(x.phone10) === clean) || null;
}



async function verifySignedAdminTokenEdge(edgeSecret, token, expectedSuperAdminPhone, env = null) {
  if (!edgeSecret || String(edgeSecret).trim().length < 8) return { ok: false, reason: "edge_secret_missing" };
  const raw = String(token || "").trim();
  const parts = raw.split(".");
  if (parts.length !== 2) return { ok: false, reason: "invalid_token_format" };
  const [payloadB64, sig] = parts;
  if (!payloadB64 || !sig) return { ok: false, reason: "invalid_token_parts" };
  const expectedSig = await hmacSha256Base64UrlEdge(String(edgeSecret) + "|SA_V1", payloadB64);
  if (sig.length !== expectedSig.length) return { ok: false, reason: "signature_mismatch" };
  let diff = 0;
  for (let i = 0; i < sig.length; i++) diff |= sig.charCodeAt(i) ^ expectedSig.charCodeAt(i);
  if (diff !== 0) return { ok: false, reason: "signature_mismatch" };
  try {
    const payload = JSON.parse(fromBase64UrlStrEdge(payloadB64));
    if (!payload || !payload.p) return { ok: false, reason: "wrong_admin_phone" };
    if (!payload.exp || Date.now() > Number(payload.exp)) return { ok: false, reason: "token_expired" };
    if (env && !(await checkAdminTokenNotRevokedEdge(env, payload))) {
      return { ok: false, reason: "token_revoked" };
    }
    const isMasterOwner = payload.p === expectedSuperAdminPhone;
    const coRec = (!isMasterOwner && env) ? (await getCoAdminRecordEdge(env, payload.p)) : null;
    const isCoAdmin = !!coRec;
    if (!isMasterOwner && !isCoAdmin) return { ok: false, reason: "wrong_admin_phone" };
    const permissions = isMasterOwner ? ALL_COADMIN_PERMS.slice() : (Array.isArray(coRec.permissions) ? coRec.permissions : []);
    return {
      ok: true,
      phone10: payload.p,
      isMasterOwner,
      isCoAdmin,
      permissions,
      deviceId: payload.d || "",
      iat: payload.iat || 0,
      exp: payload.exp
    };
  } catch (_) {
    return { ok: false, reason: "payload_parse_error" };
  }
}

async function hydratePhoneDirectoryFromKv(env) {
  if (kvPhoneDirHydrated) return;
  kvPhoneDirHydrated = true;
  if (edgePhoneDirectory.size > 0) return;
  const saved = await kvGetJson(env, "phone_dir_v1");
  if (saved && typeof saved === "object") {
    for (const [k, v] of Object.entries(saved)) {
      if (k && v) edgePhoneDirectory.set(k, v);
    }
  }
}

function persistPhoneDirectoryToKv(env, ctx) {
  if (!env || !env.PL_KV) return;
  const obj = {};
  for (const [k, v] of edgePhoneDirectory.entries()) obj[k] = v;
  const p = kvPutJson(env, "phone_dir_v1", obj, 86400);
  if (ctx && typeof ctx.waitUntil === "function") ctx.waitUntil(p);
}

function invalidateDashCaches(env, ctx, partnerPhone10) {
  edgeSaDashCache.data = null;
  edgeSaDashCache.fetchedAt = 0;
  edgeSaDashCache.expiresAt = 0;
  if (env && env.PL_KV) {
    const p1 = kvDelete(env, "sa_dash_v1");
    if (ctx && typeof ctx.waitUntil === "function") ctx.waitUntil(p1);
  }
  if (partnerPhone10) {
    edgePartnerDashCache.delete(partnerPhone10);
    if (env && env.PL_KV) {
      const p2 = kvDelete(env, "partner_dash_" + partnerPhone10);
      if (ctx && typeof ctx.waitUntil === "function") ctx.waitUntil(p2);
    }
  } else {
    edgePartnerDashCache.clear();
  }
}

const edgeAttempts = new Map(); // attemptKey -> { id, order, index, tried, usable, done, updatedAt }
let edgeWaPoolCache = { pool: [], expiresAt: 0 }; // Shared Edge RAM WhatsApp key pool cache (5-min TTL)
// Super-Fast Edge RAM Phone Directory & OTP Security Stores
const edgePhoneDirectory = new Map(); // phone10 -> { key, row, active, licenceStatus, validityActive, validityExpired, expiryDate, userName, supportEmail }
let edgePhoneMirrorMeta = { loadedAt: 0, expiresAt: 0, textplateApiKey: "", textplateTemplateId: "" };
const edgeOtpResendCooldown = new Map(); // phone10 -> cooldownUntilMs
async function count283(env,id,n,max){
 if(!env.DB)return null;
 return stmt(env.DB,'INSERT INTO pl_config(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=CAST(v AS INTEGER)+excluded.v WHERE CAST(v AS INTEGER)<? RETURNING v',id,n,max).first();
}
async function otp283(env,p,valid){
 if(!env.PL_KV||!env.DB)return 0;
 const key='guard:'+Math.ceil(p.e/1000)+':otp:'+p.n;
 if(Number(await env.PL_KV.get(key))>=OTP_MAX_ATTEMPTS)return 0;
 const row=await count283(env,key,valid?OTP_MAX_ATTEMPTS:1,OTP_MAX_ATTEMPTS);
 if(!row)return 0;
 try{await env.PL_KV.put(key,String(row.v),{expirationTtl:600})}catch(_){}
 return Number(row.v);
}
async function ip283(request,env,secret,kind,limit,sec){
 const ip=request.headers.get('CF-Connecting-IP')||'unknown';
 const bucket=(Math.floor(Date.now()/1000/sec)+1)*sec;
 return count283(env,'guard:'+bucket+':'+kind+':'+await hmacSha256HexEdge(secret,ip),1,limit);
}
async function captcha283(request,env,p){
 if(!env.TURNSTILE_SECRET||!env.TURNSTILE_HOSTS)return false;
 const response=String(p.turnstileToken||p['cf-turnstile-response']||'');
 if(!response||response.length>2048)return false;
 const r=await fetch('https://challenges.cloudflare.com/turnstile/v0/siteverify',{method:'POST',body:new URLSearchParams({secret:env.TURNSTILE_SECRET,response,remoteip:request.headers.get('CF-Connecting-IP')||''})});
 if(!r.ok)return false;
 const x=await r.json();
 return x.success===true&&x.action==='trial'&&env.TURNSTILE_HOSTS.split(',').map(v=>v.trim()).includes(x.hostname);
}
function window283(k){return 'guard:'+(Math.floor(Date.now()/3600000)+1)*3600+':returns:'+k}
// One manifest per local result-store transaction. Fingerprints only, no raw contacts.
async function authorizeBatch19(env,k,dev,p,reserve){
 const ids=p.items19;
 if(!Array.isArray(ids)||!ids.length||ids.length>4096||
    ids.some(x=>typeof x!=='string'||!/^[a-f0-9]{24}$/.test(x))||new Set(ids).size!==ids.length||
    typeof p.run19!=='string'||!/^[a-f0-9]{24}$/.test(p.run19)||
    typeof p.nonce19!=='string'||!/^[a-f0-9-]{32,36}$/.test(p.nonce19))return null;
 const secret=getConfiguredEdgeSecret(env);
 if(!secret)return null;
 const stamp=await hmacSha256Base64UrlEdge(secret,JSON.stringify(['rows19',k,dev,p.run19,p.nonce19,ids]));
 const eventId='batch19:'+p.run19+':'+stamp;
 if(reserve)return {action:'reserve',eventId,qty:ids.length};
 if(eventId!==p.eventId || !Array.isArray(p.committed19))return null;
 const indices=p.committed19;
 if(indices.some(i=>!Number.isInteger(i)||i<0||i>=ids.length)||new Set(indices).size!==indices.length)return null;
 if(p.saved!==undefined&&p.saved!==indices.length)return null;
 const prefix19='seen19:'+k+':'+p.run19+':';
 return {action:'settle',eventId,saved:indices.length,prefix19,unique19:JSON.stringify(indices.map(i=>ids[i]).sort())};
}
function engine19(operation){
 if(['simpleSearch','advancedSearch'].includes(operation))return 'scrappa';
 if(['maps','places','search'].includes(operation))return 'serper';
 if(operation==='textSearch')return 'googlemaps';
 if(['createTask','submitTask','runActor','getTask','pollTask','getRun','getTaskResult','downloadResult','getBalance','balance','validateKey','testKey'].includes(operation))return 'numberchecker';
 return '';
}
async function route19(env,k,dev,id,operation){
 return id+'.'+await hmacSha256Base64UrlEdge(getConfiguredEdgeSecret(env),JSON.stringify(['permit19',k,dev,id,operation,engine19(operation)]));
}

function extractPage19(provider,data,payload){
    function asString(value) {
        if (value === null || typeof value === 'undefined') return '';
        if (Array.isArray(value)) {
            return value.map(v => asString(v)).filter(Boolean).join(', ');
        }
        if (typeof value === 'object') {
            if ('text' in value) return asString(value.text);
            if ('value' in value) return asString(value.value);
            if ('name' in value) return asString(value.name);
            try { return JSON.stringify(value); } catch (e) { return ''; }
        }
        return String(value).trim();
    }

    function hashString(input) {
        const str = String(input || '');
        let hash = 0;
        for (let i = 0; i < str.length; i += 1) {
            hash = ((hash << 5) - hash) + str.charCodeAt(i);
            hash |= 0;
        }
        return Math.abs(hash).toString(36);
    }

    function compactText(value) {
        return String(value || '').toLowerCase().replace(/\s+/g, ' ').trim();
    }

    function extractItems(payload, dedupeMode) {
            const out = [];
            const rawDuplicates = [];
            const seen = new Set();
            const placeIdOnly = String(dedupeMode || '').toLowerCase() === 'place_id_only';
            const add = item => {
                if (!item || typeof item !== 'object') return;
                if (placeIdOnly) {
                    const placeId = compactText(item.place_id || item.placeId || item.placeID || item.googlePlaceId || item.googleMapsPlaceId || '');
                    if (placeId) {
                        const key = 'place:' + placeId;
                        if (seen.has(key)) {
                            rawDuplicates.push(item);
                            return;
                        }
                        seen.add(key);
                    }
                    out.push(item);
                    return;
                }
                const key = compactText([
                    item.place_id || item.placeId || item.business_id || item.businessId || '',
                    item.name || item.title || '',
                    item.full_address || item.address || ''
                ].join('|')) || hashString(JSON.stringify(item));
                if (seen.has(key)) {
                    rawDuplicates.push(item);
                    return;
                }
                seen.add(key);
                out.push(item);
            };
            const push = arr => { if (Array.isArray(arr)) arr.forEach(add); };
            push(payload && payload.items);
            push(payload && payload.results);
            if (payload && payload.data && typeof payload.data === 'object') {
                push(payload.data.items);
                push(payload.data.results);
            }
            out._rawDuplicates = rawDuplicates;
            return out;
        }
    function extractPlaces(payload) {
            const out = [];
            const seen = new Set();
            const addOne = item => {
                if (!item || typeof item !== 'object') return;
                const key = [
                    item.placeId || item.place_id || item.cid || item.fid || '',
                    item.title || item.name || '',
                    item.address || item.formattedAddress || ''
                ].join('|');
                const compact = compactText(key) || hashString(asString(item));
                if (seen.has(compact)) return;
                seen.add(compact);
                out.push(item);
            };
            const pushArray = arr => {
                if (Array.isArray(arr)) arr.forEach(addOne);
            };
            const pushSingle = obj => {
                if (obj && typeof obj === 'object' && !Array.isArray(obj)) addOne(obj);
            };
            pushArray(payload && payload.places);
            pushArray(payload && payload.localResults);
            pushArray(payload && payload.local_results);
            pushArray(payload && payload.placesResults);
            pushArray(payload && payload.places_results);
            pushArray(payload && payload.mapsResults);
            pushArray(payload && payload.maps_results);
            pushArray(payload && payload.results);
            // Serper Maps detail calls can return a single object instead of only a list.
            pushSingle(payload && payload.place);
            pushSingle(payload && payload.placeInfo);
            pushSingle(payload && payload.place_info);
            pushSingle(payload && payload.result);
            if (payload && payload.data && typeof payload.data === 'object') {
                pushArray(payload.data.places);
                pushArray(payload.data.localResults);
                pushArray(payload.data.local_results);
                pushArray(payload.data.places_results);
                pushArray(payload.data.mapsResults);
                pushArray(payload.data.maps_results);
                pushArray(payload.data.results);
                pushSingle(payload.data.place);
                pushSingle(payload.data.placeInfo);
                pushSingle(payload.data.place_info);
                pushSingle(payload.data.result);
            }
            return out;
        }

    function canonical(place){
        const row={...place};
        if(provider==='scrappa'){
            const phones = place && (place.phone_numbers || place.phoneNumbers || place.phones);
            const phone = Array.isArray(phones) ? phones.find(Boolean) : (phones || place.phone_number || place.phoneNumber || place.phone || '');
            if (phone) {
                row.phone = phone;
                row.phone_number = phone;
                row.phoneNumber = phone;
            }
            if (place && place.full_address && !row.address) row.address = place.full_address;
            if (place && place.place_id && !row.placeId) row.placeId = place.place_id;
            if (place && place.placeId && !row.place_id) row.place_id = place.placeId;
            if (place && place.review_count != null && row.reviewCount == null) row.reviewCount = place.review_count;
            if (place && place.rating != null && row.review == null) row.review = place.rating;
            if (place && place.zip_code && !row.pincode) row.pincode = place.zip_code;
            if (place && place.current_status && !row.status) row.status = place.current_status;
            if (place && place.type && !row.category) row.category = place.type;
            if (place && Array.isArray(place.subtypes) && !row.categories) row.categories = place.subtypes.join(', ');
            if (place && place.business_id) {
                
                row.business_id = place.business_id;
            }

        }else{
            if (place && place.title && !row.name) row.name = place.title;
            if (place && place.name && !row.title) row.title = place.name;
            if (place && place.ratingCount && !row.reviewCount) row.reviewCount = place.ratingCount;
            if (place && place.reviewsCount && !row.reviewCount) row.reviewCount = place.reviewsCount;


        }
        return row;
    }
    const rows=provider==='scrappa'?extractItems(data,payload?.dedupeMode):extractPlaces(data);
    return {entries19:rows.map(canonical),skipped19:(rows._rawDuplicates||[]).map(canonical),
        ll:data.ll,searchParameters:data.searchParameters,parameters:data.parameters};
}

async function permit283(env,k,dev,a,op19){
 if(!a||!a.enabled||!a.unlimited&&a.balance<1||JSON.parse(a.profile).scraping===false)return jsonResponse({status:'denied'},403);
 const id='probe:'+crypto.randomUUID(),t=Date.now();
 const row=await stmt(env.DB,'SELECT v FROM pl_config WHERE k=?',window283(k)).first();
 if(!a.unlimited&&Number(row?.v||0)>=Number(env.MAX_UNCONFIRMED_RESULTS||2000))return jsonResponse({status:'review',message:'Too many unconfirmed results. Retry next hour or contact support.'},429);
 const hold=await stmt(env.DB,"INSERT INTO pl_events(id,k,device,qty,created,until_ms) SELECT ?,k,?,1,?,? FROM pl_accounts WHERE k=? AND enabled=1 AND (unlimited=1 OR balance>(SELECT COALESCE(SUM(qty),0) FROM pl_events WHERE k=? AND settled IS NULL AND until_ms>?)) AND (SELECT COUNT(*) FROM pl_events WHERE k=? AND settled IS NULL AND until_ms>? AND id LIKE 'probe:%')<16 RETURNING id",id,dev,t,t+90000,k,k,t,k,t).first();
 return hold?jsonResponse({status:'ok',permit:op19?await route19(env,k,dev,id,op19):id}):jsonResponse({status:'busy',message:'Insufficient free credit or pending requests'},409);
}
async function claim283(env,k,d,id){
 if(!/^probe:[a-f0-9-]{36}$/.test(id))return false;
 return !!await stmt(env.DB,"UPDATE pl_events SET saved=0 WHERE id=? AND k=? AND device=? AND qty=1 AND saved IS NULL AND settled IS NULL AND until_ms>? AND EXISTS(SELECT 1 FROM pl_accounts WHERE k=? AND enabled=1 AND (balance>0 OR unlimited=1)) RETURNING id",id,k,d,Date.now(),k).first();
}
async function finish283(env,k,id,n){
 const ops=[stmt(env.DB,'DELETE FROM pl_events WHERE id=? AND k=? AND saved=0 AND settled IS NULL',id,k)];
 if(n>0)ops.push(stmt(env.DB,'INSERT INTO pl_config(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=CAST(v AS INTEGER)+excluded.v',window283(k),n));
 await env.DB.batch(ops);
}

const edgeUsedOtpNonces = new Map();     // nonce -> expiresAtMs
// Autopilot Central API Pool Caches (80% warning & 100% auto-shift in Cloudflare Edge RAM!)
let edgeCentralPools = {};               // provider -> Array<{ id, row, apiKey, usage, limit, pool }>
const edgeCentralKeyUsage = new Map();   // apiId -> liveUsedCount
const edgePoolAlertDedup = new Map();    // apiId|threshold -> timestampMs

const CORS_HEADERS = {
  "Access-Control-Allow-Origin": "*",
  "X-Content-Type-Options": "nosniff",
  "X-Frame-Options": "DENY",
  "Referrer-Policy": "no-referrer",
  "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
  "Access-Control-Allow-Headers": "Content-Type, Accept, Authorization, X-Requested-With, X-Admin-Token, X-Super-Admin-Token, X-Session-Token, X-PL-Phone, X-PL-Device",
  "Cache-Control": "no-store, no-cache, must-revalidate"
};

function jsonResponse(obj, status = 200) {
  const payload = Object.assign({}, obj || {}, {
    backend: "PocketLeadsBackend",
    version: obj?.version || "10.28.22",
    workerVersion:"10.28.22",
    edgeAccelerated: true
  });
  return new Response(JSON.stringify(payload), {
    status,
    headers: Object.assign({ "Content-Type": "application/json; charset=utf-8" }, CORS_HEADERS)
  });
}

function normalizeLicenceKey(key) {
  return String(key || "")
    .replace(/[\u200B-\u200D\uFEFF\u00A0]/g, "")
    .trim()
    .replace(/[‐‑‒–—―]/g, "-")
    .replace(/^[`'"<>{}\[\]()]+|[`'"<>{}\[\](),;]+$/g, "")
    .replace(/\s+/g, "")
    .toUpperCase();
}

function normalizeAction(action) {
  const a = String(action || "").toLowerCase().replace(/[^a-z0-9]/g, "");
  if (a === "getapiconfig" || a === "getconfig" || a === "apiconfig" || a === "getapikey") return "getapiconfig";
  if (a === "reportleadmetrics" || a === "reportuniqueleads" || a === "uniqueleadcount" || a === "leadmetrics") return "reportleadmetrics";
  if (a === "providerproxy" || a === "proxyprovider" || a === "secureproxy" || a === "providerrequest") return "providerproxy";
  if (a === "getlicencestatus" || a === "licencestatus" || a === "licenseinfo" || a === "planstatus" || a === "accountbootstrap") return "accountbootstrap";
  if (a === "getnotifications" || a === "notifications") return "getnotifications";
  if (a === "checkphoneregistered" || a === "checkphone" || a === "verifyphone" || a === "phonecheck") return "checkphoneregistered";
  if (a === "sendotp" || a === "requestotp" || a === "otp" || a === "sendphoneotp") return "sendotp";
  if (a === "verifyotp" || a === "loginotp" || a === "activateotp" || a === "verifyphoneotp") return "verifyotp";
  if (a === "partnerdashboard" || a === "getpartnerdashboard" || a === "partnerstatus") return "partnerdashboard";
  if (a === "partnerbuyslots" || a === "buypartnerslots" || a === "partnerslotorder") return "partnerbuyslots";
  if (a === "partnerverifypayment" || a === "verifypartnerpayment") return "partnerverifypayment";
  if (a === "partnercreatecustomer" || a === "createpartnercustomer" || a === "partnerselluser") return "partnercreatecustomer";
  if (a === "websitecreatecustomer" || a === "createwebsitecustomer") return "websitecreatecustomer";
  return a;
}

function normalizeProvider(p) {
  const s = String(p || "").trim().toLowerCase().replace(/[\s_.\-]+/g, "_");
  if (/^(google_place|googleplaces|googlemaps|maps|google_place_api|google_maps|google_places|places_api)$/.test(s)) return "googlemaps";
  if (/^(scrappa|scrappa_api|scrappa_co|scrappa_maps)$/.test(s)) return "scrappa";
  if (/^(serper|serper_dev|serper_api|google_serper)$/.test(s)) return "serper";
  if (/^(numberchecker|numberchecker_cloud|numbercheckercloud|nccloud|numbercheckerai|numbercheckerapi|nc|whatsapp)$/.test(s)) return "numberchecker";
  return s;
}

async function parseIncomingRequest(request) {
  const reqUrl = new URL(request.url);
  const params = {};
  for (const [k, v] of reqUrl.searchParams.entries()) {
    params[k] = v;
  }
  if (params._pl_body) {
    try {
      const fromQuery = JSON.parse(params._pl_body);
      if (fromQuery && typeof fromQuery === "object") Object.assign(params, fromQuery);
    } catch (_) {}
  }
  if (request.method === "POST") {
    try {
      const text = await request.text();
      if (text) {
        const parsed = JSON.parse(text);
        if (parsed && typeof parsed === "object") Object.assign(params, parsed);
      }
    } catch (_) {}
  }
  if (params.payload && typeof params.payload === "string") {
    try { params.payload = JSON.parse(params.payload); } catch (_) {}
  }
  if (params.autoBegin === "true") params.autoBegin = true;
  if (params.fastRamProxy === "true") params.fastRamProxy = true;
  if (params.keyRow) params.keyRow = Number(params.keyRow) || params.keyRow;
  return params;
}

async function callAppsScriptBackend(gasUrl, payload, timeoutMs = 45000) {
  const startedAt = Date.now();
  const bodyJson = JSON.stringify(payload || {});
  const u = new URL(gasUrl);
  const actName = (payload && payload.action) ? String(payload.action) : "unknown";
  if (payload && payload.action) u.searchParams.set("action", actName);
  if (payload && payload.key) u.searchParams.set("key", String(payload.key));
  if (payload && payload.deviceId) u.searchParams.set("deviceId", String(payload.deviceId));
  const effTimeout = Math.max(25000, Number(timeoutMs) || 45000);
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), effTimeout);
  try {
    const resp = await fetch(u.toString(), {
      method: "POST",
      headers: { "Content-Type": "text/plain;charset=utf-8", "Accept": "application/json" },
      body: bodyJson,
      redirect: "follow",
      signal: controller.signal
    });
    clearTimeout(timer);
    const elapsedMs = Date.now() - startedAt;
    const text = await resp.text();
    try {
      const parsed = JSON.parse(text);
      if (parsed && typeof parsed === "object" && !parsed._gasElapsedMs) parsed._gasElapsedMs = elapsedMs;
      return parsed;
    } catch (_) {
      return {
        status: "error",
        errorCode: "GAS_NON_JSON_RESPONSE",
        httpStatus: resp.status,
        message: `Google Apps Script (${actName}) returned non-JSON HTTP ${resp.status} after ${elapsedMs}ms: ${text.slice(0, 240)}`
      };
    }
  } catch (err) {
    clearTimeout(timer);
    const elapsedMs = Date.now() - startedAt;
    const rawMsg = String((err && err.message) || err || "");
    const isAbort = /abort|timed?\s*out/i.test(rawMsg);
    return {
      status: "error",
      errorCode: isAbort ? "GAS_TIMEOUT_ABORT" : "GAS_FETCH_ERROR",
      elapsedMs,
      message: isAbort
        ? `[FAIL AT CLOUDFLARE -> APPS SCRIPT] Action "${actName}" timed out after ${elapsedMs}ms (limit: ${effTimeout}ms). Make sure you deployed the latest apps_script_code.js via Deploy > Manage deployments > Edit > New version.`
        : `[FAIL AT CLOUDFLARE -> APPS SCRIPT] Action "${actName}" failed after ${elapsedMs}ms: ${rawMsg}`
    };
  }
}

function scrappaFingerprint(item, dedupeMode) {
  item = item && typeof item === "object" ? item : {};
  const norm = v => String(v == null ? "" : v).toLowerCase().replace(/\s+/g, " ").trim();
  const place = item.place_id || item.placeId || item.placeID || item.googlePlaceId || item.googleMapsPlaceId || "";
  if (place) return "place:" + norm(place);
  if (String(dedupeMode || "").toLowerCase() === "place_id_only") return "";
  const businessId = item.scrappa_business_id || item.business_id || item.businessId || "";
  if (businessId) return "scrappa_business:" + norm(businessId);
  const cid = item.cid || "";
  if (cid && norm(cid).length >= 6) return "cid:" + norm(cid);
  const phones = item.phone_numbers || item.phoneNumbers || item.phones || "";
  let phone = Array.isArray(phones) ? (phones.filter(Boolean)[0] || "") : (phones || item.phone_number || item.phoneNumber || item.phone || "");
  phone = String(phone || "").replace(/\D+/g, "");
  const name = norm(item.company_name || item.companyName || item.name || item.title || "");
  const address = norm(item.address || item.full_address || item.fullAddress || item.formatted_address || item.formattedAddress || "");
  const website = norm(item.website || item.websiteUrl || item.websiteURL || item.domain || "");
  if (phone && name) return "phone_name:" + phone + "|" + name;
  if (name && address) return "name_address:" + name + "|" + address;
  if (website && name) return "site_name:" + website + "|" + name;
  return "";
}

function filterUniqueScrappaItems(items, excludeKeys, cap, dedupeMode) {
  const excluded = new Set((Array.isArray(excludeKeys) ? excludeKeys : []).map(k => String(k || "").trim()).filter(Boolean));
  const seen = new Set();
  const out = [];
  const max = Math.max(0, parseInt(cap, 10) || 0);
  for (const item of (Array.isArray(items) ? items : [])) {
    const key = scrappaFingerprint(item, dedupeMode);
    if (key && (excluded.has(key) || seen.has(key))) continue;
    if (key) seen.add(key);
    out.push(item);
    if (max > 0 && out.length >= max) break;
  }
  return out;
}

function trimAndCountProviderResults(provider, operation, data, maxCount, payload) {
  const hasFiniteCap = maxCount !== null && typeof maxCount !== "undefined" && Number.isFinite(Number(maxCount));
  const cap = hasFiniteCap ? Math.max(0, parseInt(maxCount, 10) || 0) : UNLIMITED_USAGE_LIMIT;
  let rawCount = 0;

  if (provider === "googlemaps" && operation === "textSearch" && data && typeof data === "object") {
    const g = Object.assign({}, data);
    const allPlaces = Array.isArray(data.places) ? data.places : [];
    rawCount = allPlaces.length;
    g.places = allPlaces.slice(0, cap);
    return { data: g, count: g.places.length, rawCount };
  }
  if (provider === "scrappa" && /^(simpleSearch|advancedSearch)$/.test(operation) && data && typeof data === "object") {
    const scrappaOut = Object.assign({}, data);
    const excludes = payload && Array.isArray(payload.excludeKeys) ? payload.excludeKeys : [];
    if (Array.isArray(data.items)) {
      rawCount = data.items.length;
      scrappaOut.items = filterUniqueScrappaItems(data.items, excludes, cap, payload && payload.dedupeMode);
      return { data: scrappaOut, count: scrappaOut.items.length, rawCount };
    }
    if (data.data && typeof data.data === "object" && Array.isArray(data.data.items)) {
      rawCount = data.data.items.length;
      scrappaOut.data = Object.assign({}, data.data, { items: filterUniqueScrappaItems(data.data.items, excludes, cap, payload && payload.dedupeMode) });
      return { data: scrappaOut, count: scrappaOut.data.items.length, rawCount };
    }
    if (Array.isArray(data.results)) {
      rawCount = data.results.length;
      scrappaOut.results = filterUniqueScrappaItems(data.results, excludes, cap, payload && payload.dedupeMode);
      return { data: scrappaOut, count: scrappaOut.results.length, rawCount };
    }
  }
  if (provider === "serper" && data && typeof data === "object") {
    const out = Object.assign({}, data);
    const rows = [];
    const seen = new Set();
    const keys = ["places", "localResults", "local_results", "placesResults", "places_results", "mapsResults", "maps_results", "results", "organic"];
    const singles = ["place", "placeInfo", "place_info", "result"];
    let recognized = false;
    const add = (item) => {
      if (!item || typeof item !== "object") return;
      let id = String(item.placeId || item.place_id || item.cid || item.fid || "") + "|" + String(item.title || item.name || "") + "|" + String(item.address || item.formattedAddress || "");
      if (id === "||") id = JSON.stringify(item);
      if (!seen.has(id)) { seen.add(id); rows.push(item); }
    };
    const collect = (obj) => {
      keys.forEach(k => { if (Array.isArray(obj[k])) { recognized = true; obj[k].forEach(add); } delete obj[k]; });
      singles.forEach(k => { if (obj[k] && typeof obj[k] === "object") { recognized = true; add(obj[k]); } delete obj[k]; });
    };
    collect(out);
    if (data.data && typeof data.data === "object" && !Array.isArray(data.data)) {
      out.data = Object.assign({}, data.data);
      collect(out.data);
    }
    if (!recognized) throw new Error("Unsupported Serper response shape.");
    out.places = rows.slice(0, cap);
    return { data: out, count: out.places.length, rawCount: rows.length };
  }
  return { data, count: 0, rawCount: 0 };
}

function buildProviderRequestSpec(provider, operation, payload, apiKey, cap) {
  payload = payload || {};
  const body = payload.body || payload;
  if (provider === "scrappa") {
    const q = String(payload.query || "").trim();
    if (!/^(simpleSearch|advancedSearch)$/.test(operation) || !q) throw new Error("Invalid Scrappa query");
    const params = [
      "query=" + encodeURIComponent(q),
      "limit=" + Math.min(200, cap),
      "page=" + Math.max(0, parseInt(payload.page, 10) || 0),
      "hl=" + encodeURIComponent(String(payload.hl || "en"))
    ];
    if (payload.gl) params.push("gl=" + encodeURIComponent(String(payload.gl)));
    if (payload.fields) params.push("fields=" + encodeURIComponent(String(payload.fields)));
    return {
      url: "https://scrappa.co/api/maps/simple-search?" + params.join("&"),
      options: { method: "GET", headers: { "X-API-KEY": apiKey, "Accept": "application/json" } }
    };
  }
  if (provider === "serper") {
    if (!/^(maps|places|search)$/.test(operation) || !String(body.q || "").trim()) throw new Error("Invalid Serper request");
    const data = { q: String(body.q), page: Math.max(1, Math.min(50, Number(body.page) || 1)), num: Math.min(20, cap) };
    ["gl", "hl", "ll", "location"].forEach(n => { if (body[n]) data[n] = String(body[n]); });
    return {
      url: "https://google.serper.dev/" + (operation === "places" ? "places" : (operation === "search" ? "search" : "maps")),
      options: { method: "POST", headers: { "X-API-KEY": apiKey, "Content-Type": "application/json", "Accept": "application/json" }, body: JSON.stringify(data) }
    };
  }
  if (provider === "googlemaps") {
    if (operation !== "textSearch" || !String(body.textQuery || "").trim()) throw new Error("Invalid Google Maps request");
    const g = { textQuery: String(body.textQuery), pageSize: Math.min(20, cap) };
    if (body.pageToken) g.pageToken = String(body.pageToken);
    return {
      url: "https://places.googleapis.com/v1/places:searchText",
      options: {
        method: "POST",
        headers: {
          "X-Goog-Api-Key": apiKey,
          "X-Goog-FieldMask": "places.id,nextPageToken",
          "Content-Type": "application/json",
          "Accept": "application/json"
        },
        body: JSON.stringify(g)
      }
    };
  }
  throw new Error("Unsupported edge provider: " + provider);
}

async function fetchUpstreamProvider(url, options) {
  const startedAt = Date.now();
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 45000);
  try {
    const resp = await fetch(url, Object.assign({}, options, { signal: controller.signal }));
    clearTimeout(timer);
    const elapsedMs = Date.now() - startedAt;
    const code = resp.status;
    const contentType = String(resp.headers.get("content-type") || "");
    const text = await resp.text();
    let parsed = null;
    try { parsed = JSON.parse(text); } catch (_) { parsed = text; }
    if (code < 200 || code >= 300) {
      let detail = "";
      if (parsed && typeof parsed === "object") {
        detail = (parsed.error && (parsed.error.message || parsed.error.detail || parsed.error.description || parsed.error.status || (typeof parsed.error === "string" ? parsed.error : ""))) || parsed.message || parsed.detail || parsed.msg || "";
        if (!detail && parsed.error && typeof parsed.error === "object") {
          try { detail = JSON.stringify(parsed.error); } catch (_) {}
        }
      }
      if (!detail && typeof parsed === "string") detail = parsed.slice(0, 400);
      return {
        ok: false,
        httpStatus: code,
        elapsedMs,
        contentType,
        url,
        message: String(detail || ("Provider HTTP " + code)).slice(0, 600),
        rawPreview: String(text || "").slice(0, 300),
        data: parsed
      };
    }
    return {
      ok: true,
      httpStatus: code,
      elapsedMs,
      contentType,
      url,
      rawPreview: String(text || "").slice(0, 300),
      data: parsed
    };
  } catch (err) {
    clearTimeout(timer);
    const elapsedMs = Date.now() - startedAt;
    const rawErrMsg = String((err && err.message) || "Upstream provider unreachable");
    const isAbort = /abort|timed?\s*out/i.test(rawErrMsg);
    return {
      ok: false,
      httpStatus: 504,
      elapsedMs,
      url,
      errorCode: isAbort ? "UPSTREAM_TIMEOUT_ABORT" : "PROVIDER_UNAVAILABLE",
      upstreamCode: isAbort ? "TIMEOUT" : "ADDRESS_UNAVAILABLE",
      message: isAbort
        ? `[FAIL AT UPSTREAM API] Request to ${url} timed out after ${elapsedMs}ms (45s limit).`
        : `[FAIL AT UPSTREAM API] Request to ${url} failed after ${elapsedMs}ms: ${rawErrMsg}`,
      data: null
    };
  }
}

function classifyProviderFailure(r) {
  const status = Number(r && r.httpStatus) || 0;
  if (status === 429) return "PROVIDER_RATE_LIMIT";
  if (status === 402) return "PROVIDER_QUOTA";
  if (status === 401 || status === 403) return "PROVIDER_AUTH";
  const code = String((r && r.data && r.data.error && (r.data.error.code || r.data.error.type)) || "").toLowerCase();
  if (/^(insufficient_quota|quota_exceeded|billing_hard_limit_reached|credit_exhausted)$/.test(code)) return "PROVIDER_QUOTA";
  return "PROVIDER_UNAVAILABLE";
}

function redactSecret(val, secret) {
  if (!secret || val == null) return val;
  try {
    const s = JSON.stringify(val);
    if (!s.includes(secret)) return val;
    return JSON.parse(s.split(secret).join("[REDACTED]"));
  } catch (_) {
    return val;
  }
}

function accumulateEdgeDelta(kh, provider, apiId, calls, results) {
  let d = edgeMetricsDeltas.get(kh);
  if (!d) {
    d = { firstAt: Date.now(), totalCalls: 0, uCalls: {}, uResults: {}, kCalls: {}, kResults: {} };
    edgeMetricsDeltas.set(kh, d);
  }
  if (calls > 0 && provider) {
    d.totalCalls += calls;
    d.uCalls[provider] = (d.uCalls[provider] || 0) + calls;
    if (apiId) d.kCalls[apiId] = (d.kCalls[apiId] || 0) + calls;
  }
  if (results > 0 && provider) {
    d.uResults[provider] = (d.uResults[provider] || 0) + results;
    if (apiId) d.kResults[apiId] = (d.kResults[apiId] || 0) + results;
  }
  return d;
}

async function flushEdgeDeltaToGas(gasUrl, edgeSecret, normKey, kh) {
  const d = edgeMetricsDeltas.get(kh);
  if (!d || d.totalCalls <= 0) return;
  edgeMetricsDeltas.delete(kh);
  try {
    await callAppsScriptBackend(gasUrl, {
      action: "cfEdgeFlushMetrics",
      edgeSecret,
      key: normKey,
      delta: d
    }, 18000);
  } catch (_) {}
}


// Bound cold session reads across isolates. Lease expires if the isolate stops.
// The session cache is only reachable after D1 has rechecked this device, session token and account.
const utf281=new TextEncoder();
async function sessionKey281(secret){
  const bytes=await crypto.subtle.digest('SHA-256',utf281.encode('PocketLeads/session/1/'+secret));
  return crypto.subtle.importKey('raw',bytes,{name:'AES-GCM'},false,['encrypt','decrypt']);
}
async function readProfile281(env,secret,key,device,force){
  const auth=env.verifiedSession;
  if(!auth||auth.key!==key||auth.device!==device)return null;
  const id=await hmacSha256Base64UrlEdge(secret,JSON.stringify(['profile-v1',key,device]));
  const epoch=(await env.DB.prepare("SELECT v FROM pl_config WHERE k='api_epoch'").first())?.v||'initial';
  const binding=await hmacSha256Base64UrlEdge(secret,JSON.stringify([id,epoch,auth.token,auth.rev]));
  const now=Date.now();
  const local=edgeSessions.get(key+'|'+device);
  const ctx={id,binding,epoch};
  if(!force&&local?.binding===binding&&local.expiresAt>now)return {...ctx,record:local};
  if(force){edgeSessions.delete(key+'|'+device);await stmt(env.DB,'DELETE FROM pl_api_cache WHERE id=?',id).run();return ctx;}
  const row=await stmt(env.DB,'SELECT payload,expires FROM pl_api_cache WHERE id=? AND expires>?',id,now).first();
  if(!row)return ctx;
  try{
    const raw=Uint8Array.from(atob(row.payload),x=>x.charCodeAt(0));
    const data=await crypto.subtle.decrypt({name:'AES-GCM',iv:raw.slice(0,12),additionalData:utf281.encode(binding+'|'+row.expires)},await sessionKey281(secret),raw.slice(12));
    const sess=JSON.parse(new TextDecoder().decode(data));
    if(sess.status==='ok'&&sess.licenceKey===key&&sess.deviceId===device)return {...ctx,record:{sess,binding,expiresAt:row.expires}};
  }catch(_){/* rotated session or unusable record: refresh with the authority */}
  return ctx;
}
async function writeProfile281(env,secret,ctx,record){
  const plain=utf281.encode(JSON.stringify(record.sess));
  if(plain.length>60000)return;
  const iv=crypto.getRandomValues(new Uint8Array(12));
  const blob=await crypto.subtle.encrypt({name:'AES-GCM',iv,additionalData:utf281.encode(ctx.binding+'|'+record.expiresAt)},await sessionKey281(secret),plain);
  const bytes=new Uint8Array(12+blob.byteLength);bytes.set(iv);bytes.set(new Uint8Array(blob),12);
  let str='';for(let i=0;i<bytes.length;i+=4096)str+=String.fromCharCode(...bytes.subarray(i,i+4096));
  await stmt(env.DB,`INSERT INTO pl_api_cache(id,expires,payload) VALUES(?,?,?)
    ON CONFLICT(id) DO UPDATE SET expires=excluded.expires,payload=excluded.payload WHERE expires<excluded.expires`,ctx.id,record.expiresAt,btoa(str)).run();
}
async function verifiedProfile281(env,gasUrl,secret,key,device,force){
  if(!env.verifiedSession||env.verifiedSession.key!==key||env.verifiedSession.device!==device)return {ok:false,errorResponse:{status:'denied'}};
  let context;
  try{context=await readProfile281(env,secret,key,device,force);}
  catch(e){if(!/no such table: (main\.)?pl_api_cache/i.test(String(e)))throw e;}
  const kh=key+'|'+device;
  if(context?.record){
    edgeSessions.set(kh,context.record);
    return {ok:true,sess:{...structuredClone(context.record.sess),verifiedD1Profile:true}};
  }
  const response=await coldSession(env,gasUrl,{action:'cfEdgeSyncSession',edgeSecret:secret,key,deviceId:device});
  if(response?.status!=='ok')return {ok:false,errorResponse:response||{status:'busy',message:'Session unavailable. Retry shortly.'}};
  if((response.licenceKey&&response.licenceKey!==key)||(response.deviceId&&response.deviceId!==device))return {ok:false,errorResponse:{status:'denied'}};
  const original=env.verifiedSession;
  const latest=await scaleGuard(env,key,device,original.token);
  if(!latest||original.rev!==env.verifiedSession.rev)return {ok:false,errorResponse:{status:latest&&!latest.unlimited&&latest.balance<=0?'credits_exhausted':'denied',message:'Session or balance changed. Refresh the account.'}};
  Object.assign(original.account,latest);
  if(context){
    const epoch=(await env.DB.prepare("SELECT v FROM pl_config WHERE k='api_epoch'").first())?.v||'initial';
    if(epoch!==context.epoch)return {ok:false,errorResponse:{status:'busy',message:'Settings changed. Retry shortly.'}};
    const record={binding:context.binding,expiresAt:Date.now()+300000,sess:{...response,licenceKey:key,deviceId:device}};
    await writeProfile281(env,secret,context,record).catch(()=>{});
    if(edgeSessions.size>=1500)edgeSessions.delete(edgeSessions.keys().next().value);
    edgeSessions.set(kh,record);
  }
  return {ok:true,sess:{...structuredClone(response),verifiedD1Profile:true}};
}

async function coldSession(env,gasUrl,payload){
  if(!scaleOn(env||{}))return callAppsScriptBackend(gasUrl,payload,20000);
  const id=crypto.randomUUID();
  const deadline=Date.now()+(env.sessionWaitMs||23000);
  for(let attempt=0;attempt<18&&Date.now()<deadline;attempt++){
    const now=Date.now();
    const result=await stmt(env.DB,`INSERT INTO pl_slots(id,until_ms) SELECT ?,?
      WHERE (SELECT COUNT(*) FROM pl_slots WHERE until_ms>?)<12`,id,now+30000,now).run();
    if(result.meta.changes){
      try{return await callAppsScriptBackend(gasUrl,payload,20000);}
      finally{await stmt(env.DB,'DELETE FROM pl_slots WHERE id=?',id).run().catch(()=>{});}
    }
    const delay=Math.min(1700,400+attempt*210)+Math.floor(Math.random()*430);
    await new Promise(resolve=>setTimeout(resolve,Math.min(delay,Math.max(0,deadline-Date.now()))));
  }
  return {status:'busy',errorCode:'SESSION_QUEUE_BUSY',retryAfterMs:1500+Math.floor(Math.random()*1500),message:'Account service busy. Retry shortly.'};
}
async function ensureEdgeSession(gasUrl, edgeSecret, normKey, deviceId, forceRefresh = false,env) {
  if(scaleOn(env||{}))return verifiedProfile281(env,gasUrl,edgeSecret,normKey,deviceId,forceRefresh);
  const kh = normKey + "|" + deviceId;
  let cached = edgeSessions.get(kh);
  if (forceRefresh || !cached || Date.now() > cached.expiresAt) {
    const syncRes = await coldSession(env,gasUrl, {
      action: "cfEdgeSyncSession",
      edgeSecret,
      key: normKey,
      deviceId
    });
    if (!syncRes || syncRes.status !== "ok") {
      return { ok: false, errorResponse: syncRes || { status: "error", message: "Unable to verify licence session." } };
    }
    if (syncRes.pools && Array.isArray(syncRes.pools.numberchecker) && syncRes.pools.numberchecker.length) {
      edgeWaPoolCache = { pool: syncRes.pools.numberchecker, expiresAt: Date.now() + 300000 };
    } else if (edgeWaPoolCache.pool.length && Date.now() < edgeWaPoolCache.expiresAt) {
      syncRes.pools = syncRes.pools || {};
      syncRes.pools.numberchecker = edgeWaPoolCache.pool;
    }
    cached = { sess: syncRes, expiresAt: Date.now() + 300000 };
    edgeSessions.set(kh, cached);
    if (!syncRes.unlimited && !edgeLiveCredits.has(normKey)) {
      edgeLiveCredits.set(normKey, Number(syncRes.availableCredit || 0));
    }
  } else if (cached && cached.sess && (!cached.sess.pools || !cached.sess.pools.numberchecker || !cached.sess.pools.numberchecker.length) && edgeWaPoolCache.pool.length && Date.now() < edgeWaPoolCache.expiresAt) {
    cached.sess.pools = cached.sess.pools || {};
    cached.sess.pools.numberchecker = edgeWaPoolCache.pool;
  }
  return { ok: true, sess: cached.sess };
}

function normalizeNumberCheckerPhoneEdge(rawPhone, defaultCountryCode) {
  const raw = String(rawPhone == null ? "" : rawPhone).trim();
  if (!raw) return "";
  let digits = raw.replace(/\D+/g, "");
  if (!digits) return "";
  const cc = String(defaultCountryCode == null ? "91" : defaultCountryCode).replace(/\D+/g, "") || "91";
  if (digits.startsWith("00") && digits.length > 10) {
    digits = digits.replace(/^00+/, "");
  }
  digits = digits.replace(/^0+/, "");
  if (!digits) return "";
  if (cc === "91") {
    // Strip trunk 0 after 91 (e.g., +91 080 6215 4084 -> 9108062154084 -> 918062154084)
    if (/^910+\d{10}$/.test(digits)) {
      return "+91" + digits.slice(-10);
    }
    if (digits.length === 12 && digits.startsWith("91")) return "+" + digits;
    if (digits.length === 10) return "+91" + digits;
    if (digits.length > 10) return "+91" + digits.slice(-10);
    return "";
  }
  if (cc && digits.startsWith(cc + "0") && digits.length > cc.length + 8) {
    digits = cc + digits.slice(cc.length).replace(/^0+/, "");
  }
  if (cc && digits.indexOf(cc) !== 0 && digits.length <= 10) return "+" + cc + digits;
  return "+" + digits;
}

function enforceUniformDigitLengthBatchEdge(e164List, defaultCc) {
  const cc = String(defaultCc || "91").replace(/\D+/g, "") || "91";
  const digitsList = [];
  for (const item of (Array.isArray(e164List) ? e164List : [])) {
    const d = String(item || "").replace(/\D+/g, "");
    if (d.length >= 8) digitsList.push(d);
  }
  if (!digitsList.length) return { uniformE164: [], majorityLen: 0, correctedCount: 0, droppedCount: 0 };

  // Find majority digit length across the batch (for India cc=91, majorityLen is 12)
  const counts = new Map();
  let majorityLen = cc === "91" ? 12 : digitsList[0].length;
  let maxFreq = 0;
  for (const d of digitsList) {
    const c = (counts.get(d.length) || 0) + 1;
    counts.set(d.length, c);
    if (c > maxFreq) {
      maxFreq = c;
      majorityLen = d.length;
    }
  }

  const subLen = Math.max(6, majorityLen - cc.length);
  const seen = new Set();
  const uniformE164 = [];
  const allValidUniform = [];
  let correctedCount = 0;
  let droppedCount = 0;

  for (let d of digitsList) {
    if (d.length !== majorityLen) {
      if (d.length > majorityLen) {
        if (d.startsWith(cc + "0")) {
          const stripped = cc + d.slice(cc.length).replace(/^0+/, "");
          if (stripped.length === majorityLen) {
            d = stripped;
            correctedCount++;
          } else if (stripped.length > subLen) {
            d = cc + stripped.slice(-subLen);
            correctedCount++;
          }
        } else {
          d = cc + d.slice(-subLen);
          correctedCount++;
        }
      }
      if (d.length !== majorityLen) {
        droppedCount++;
        continue;
      }
    }
    const e164 = "+" + d;
    allValidUniform.push(e164);
    if (!seen.has(e164)) {
      seen.add(e164);
      uniformE164.push(e164);
    }
  }

  // If user selected >= 2,000 valid leads but deduplication reduced unique numbers slightly below 2,000, preserve 2,000 lines
  if (uniformE164.length < 2000 && allValidUniform.length >= 2000) {
    for (const e164 of allValidUniform) {
      if (uniformE164.length >= 2000) break;
      uniformE164.push(e164);
    }
  }

  return { uniformE164, majorityLen, correctedCount, droppedCount };
}

function parseCsvLineEdge(line, delimiter = ",") {
  const out = [];
  let cur = "";
  let inQuotes = false;
  for (let i = 0; i < line.length; i++) {
    const ch = line.charAt(i);
    if (ch === '"') {
      if (inQuotes && line.charAt(i + 1) === '"') {
        cur += '"';
        i++;
      } else {
        inQuotes = !inQuotes;
      }
    } else if (ch === delimiter && !inQuotes) {
      out.push(cur.trim());
      cur = "";
    } else {
      cur += ch;
    }
  }
  out.push(cur.trim());
  return out;
}

function parseNumberCheckerTextEdge(text) {
  const raw = String(text == null ? "" : text).replace(/^\uFEFF/, "").trim();
  if (!raw || raw.startsWith("PK\u0003\u0004") || /[\x00-\x08]/.test(raw.slice(0, 120))) return [];
  if (raw.charAt(0) === "[" || raw.charAt(0) === "{") {
    try {
      const parsed = JSON.parse(raw);
      if (Array.isArray(parsed)) return parsed;
      if (parsed && typeof parsed === "object") {
        if (parsed.ok === false || parsed.error) return [];
        if (Array.isArray(parsed.items)) return parsed.items;
        if (Array.isArray(parsed.results)) return parsed.results;
        if (Array.isArray(parsed.data)) return parsed.data;
      }
      return [];
    } catch (_) {}
  }
  const lines = raw.split(/\r?\n/).map(l => l.trim()).filter(Boolean);
  if (!lines.length) return [];
  const firstLine = lines[0];
  const delimiter = firstLine.includes("\t") && !firstLine.includes(",") ? "\t" : (firstLine.includes(";") && !firstLine.includes(",") ? ";" : ",");
  const firstCols = parseCsvLineEdge(firstLine, delimiter).map(h => h.replace(/^['"]+|['"]+$/g, "").trim());
  const lowerHeaders = firstCols.map(h => h.toLowerCase());
  const hasHeader = lowerHeaders.some(h => /^(number|phone|mobile|phone_number|activated|whatsapp|business|status|result|valid)$/i.test(h));
  const items = [];
  for (let r = hasHeader ? 1 : 0; r < lines.length; r++) {
    const cols = parseCsvLineEdge(lines[r], delimiter);
    if (!cols.length) continue;
    const obj = {};
    if (hasHeader) {
      for (let c = 0; c < lowerHeaders.length; c++) {
        obj[lowerHeaders[c] || ("col_" + c)] = cols[c] !== undefined ? cols[c] : "";
      }
    } else {
      obj.number = cols[0] || "";
      obj.activated = cols[1] !== undefined ? cols[1] : "yes";
    }
    const num = obj.number || obj.phone || obj.mobile || obj.phone_number || cols[0] || "";
    const act = obj.activated !== undefined ? obj.activated : (obj.whatsapp !== undefined ? obj.whatsapp : (obj.status !== undefined ? obj.status : (obj.result !== undefined ? obj.result : "")));
    obj.number = String(num).trim();
    if (act !== "") obj.activated = String(act).trim();
    if (obj.number && obj.number.replace(/\D+/g, "").length >= 7) items.push(obj);
  }
  return items;
}

function mapCloudServiceSlugEdge(rawSlug) {
  const s = String(rawSlug || "").trim().toLowerCase();
  if (s === "ws-business" || s === "ws_business") return "ws-business";
  if (s === "ws-days" || s === "ws_days" || s === "ws_active") return "ws-days";
  if (s === "ws-senior" || s === "ws_senior") return "ws-senior";
  if (s === "number-status" || s === "number_status") return "number-status";
  return "whatsapp-checker";
}





async function fetchNumberCheckerMultipartEdge(url, apiKey, formFields, filePart, extraHeaders = {}) {
  const boundary = "----PocketLeadsCFBoundary" + Date.now() + Math.floor(Math.random() * 100000);
  const parts = [];
  if (filePart && filePart.content != null) {
    parts.push(
      "--" + boundary + "\r\n" +
      'Content-Disposition: form-data; name="' + (filePart.fieldName || "file") + '"; filename="' + (filePart.fileName || "numbers.txt") + '"\r\n' +
      "Content-Type: " + (filePart.contentType || "text/plain; charset=utf-8") + "\r\n\r\n" +
      String(filePart.content) + "\r\n"
    );
  }
  for (const [k, v] of Object.entries(formFields || {})) {
    if (v === undefined || v === null) continue;
    parts.push(
      "--" + boundary + "\r\n" +
      'Content-Disposition: form-data; name="' + k + '"\r\n\r\n' +
      String(v) + "\r\n"
    );
  }
  parts.push("--" + boundary + "--\r\n");
  return fetchUpstreamProvider(url, {
    method: "POST",
    headers: Object.assign({
      "X-API-Key": apiKey,
      "Authorization": "Bearer " + apiKey,
      "Content-Type": "multipart/form-data; boundary=" + boundary,
      "Accept": "application/json"
    }, extraHeaders),
    body: parts.join("")
  });
}

function triggerCentralPoolAlertEdge(gasUrl, edgeSecret, ctx, apiId, provider, threshold, usage, limit, nextApiId) {
  if (!ctx || typeof ctx.waitUntil !== "function") return;
  const dedupKey = `${apiId}|${threshold}`;
  const lastAt = edgePoolAlertDedup.get(dedupKey) || 0;
  if ((Date.now() - lastAt) < 21600000) return; // 6-hour dedup window
  edgePoolAlertDedup.set(dedupKey, Date.now());
  ctx.waitUntil(callAppsScriptBackend(gasUrl, {
    action: "sendAdminPoolAlert",
    edgeSecret,
    apiId,
    provider,
    threshold,
    usage,
    limit,
    nextApiId: nextApiId || "",
    message: `Central Pool API ${apiId} (${provider}) reached ${threshold} (${usage}/${limit}).${nextApiId ? " Auto-shifted to " + nextApiId + "." : ""}`
  }, 15000).catch(() => null));
}

function getEffectiveProviderPoolEdge(sess, provider) {
  if(sess?.verifiedD1Profile)return (sess.pools&&sess.pools[provider])||[];
  const isCentral = String((sess && sess.apiMode) || "").toLowerCase() === "central";
  if (isCentral && edgeCentralPools && Array.isArray(edgeCentralPools[provider]) && edgeCentralPools[provider].length) {
    return edgeCentralPools[provider];
  }
  return (sess && sess.pools && sess.pools[provider]) || [];
}

function selectHealthyPoolKeyEdge(sess, provider, excludeRow = 0, excludeApiId = "", gasUrl = "", edgeSecret = "", ctx = null) {
  const isCentral = String((sess && sess.apiMode) || "").toLowerCase() === "central";
        const rawPool = getEffectiveProviderPoolEdge(sess, provider);
  const now = Date.now();
  const under80 = [];
  const over80 = [];
  const soft = [];
  const exhaustedKeys = [];

  for (const k of rawPool) {
    if (excludeRow && Number(k.row) === Number(excludeRow)) continue;
    if (excludeApiId && String(k.id) === String(excludeApiId)) continue;
    const limit = Number(k.limit || UNLIMITED_USAGE_LIMIT);
    const liveUsed = Math.max(Number(k.usage || 0), edgeCentralKeyUsage.get(k.id) || 0);
    const hasFiniteLimit = limit > 0 && limit < UNLIMITED_USAGE_LIMIT;
    if (isCentral && hasFiniteLimit && liveUsed >= limit) {
      exhaustedKeys.push({ k, liveUsed, limit });
      continue; // 100% full -> auto-skip and shift to next available API!
    }
    const coolUntil = edgeKeyCooldowns.get(k.id) || 0;
    if (coolUntil > now) {
      soft.push(k);
    } else if (isCentral && hasFiniteLimit && (liveUsed / limit) >= 0.8) {
      over80.push({ k, liveUsed, limit });
    } else {
      under80.push(k);
    }
  }

  let chosen = null;
  if (under80.length) {
    const rrIdx = edgeRoundRobin.get(provider) || 0;
    edgeRoundRobin.set(provider, rrIdx + 1);
    chosen = under80[rrIdx % under80.length];
  } else if (over80.length) {
    chosen = over80[0].k;
  } else if (soft.length) {
    chosen = soft[0];
  }
  if (isCentral && gasUrl && edgeSecret) {
    for (const ex of exhaustedKeys) {
      triggerCentralPoolAlertEdge(gasUrl, edgeSecret, ctx, ex.k.id, provider, "100%", ex.liveUsed, ex.limit, chosen ? chosen.id : "");
    }
    if (!under80.length && over80.length) {
      const w = over80[0];
      triggerCentralPoolAlertEdge(gasUrl, edgeSecret, ctx, w.k.id, provider, "80%", w.liveUsed, w.limit, over80[1] ? over80[1].k.id : "");
    }
  }
  return chosen;
}

function buildPublicRouteEdge(sess, normKey, provider, keyObj, attemptId) {
  const liveCred = sess.unlimited ? "unlimited" : Number(edgeLiveCredits.get(normKey) ?? sess.availableCredit ?? 0);
  const route = {
    status: "ok",
    provider,
    managedRouting: true,
    providerPriority: sess.engines || [],
    secureProxy: true,
    edgeAccelerated: true,
    providerContract: "user_assigned_secure_proxy_v4",
    keyRow: keyObj.row,
    apiId: keyObj.id,
    usageCount: keyObj.usage || 0,
    usageLimit: keyObj.limit || UNLIMITED_USAGE_LIMIT,
    licenceCreditRemaining: liveCred,
    apiToken: "",
    sourceId: "",
    actorId: ""
  };
  if (attemptId) route.attemptId = attemptId;
  return route;
}


// ============================================================================
// SUPER-FAST EDGE PHONE DIRECTORY + TEXTPLATE 6-DIGIT OTP ENGINE (v10.19.59)
// ============================================================================
function normalizeIndianPhone10Edge(rawPhone) {
  let digits = String(rawPhone == null ? "" : rawPhone).replace(/\D+/g, "");
  if (!digits) return "";
  if (digits.startsWith("00") && digits.length > 10) digits = digits.replace(/^00+/, "");
  if (digits.length === 12 && digits.startsWith("91")) digits = digits.slice(2);
  else if (digits.length === 11 && digits.startsWith("0")) digits = digits.slice(1);
  else if (digits.length > 10 && digits.startsWith("91")) digits = digits.slice(-10);
  return /^\d{10}$/.test(digits) ? digits : "";
}

function isPlaceholderTokenEdge(val) {
  const s = String(val || "").trim();
  return !s || /^YOUR_/i.test(s) || /_HERE$/i.test(s) || /^PASTE_/i.test(s);
}

function resolveTextplateCredentialsEdge(env) {
  let apiKey = "";
  let templateId = "";
  // 1. Primary: Synced from Google Sheet 'OTP SMS Config' into Edge RAM (same safe model as Scrappa!)
  if (!isPlaceholderTokenEdge(edgePhoneMirrorMeta.textplateApiKey)) apiKey = edgePhoneMirrorMeta.textplateApiKey;
  if (!isPlaceholderTokenEdge(edgePhoneMirrorMeta.textplateTemplateId)) templateId = edgePhoneMirrorMeta.textplateTemplateId;
  // 2. Optional Cloudflare Dashboard Secret override
  if (!apiKey && env && !isPlaceholderTokenEdge(env.TEXTPLATE_API_KEY)) apiKey = String(env.TEXTPLATE_API_KEY).trim();
  if (!templateId && env && !isPlaceholderTokenEdge(env.TEXTPLATE_TEMPLATE_ID)) templateId = String(env.TEXTPLATE_TEMPLATE_ID).trim();
  return { apiKey, templateId };
}

function ingestMirrorPhonesEdge(mirrorObj) {
  if (!mirrorObj || typeof mirrorObj !== "object") return;
  if (mirrorObj.phones && typeof mirrorObj.phones === "object") {
    edgePhoneDirectory.clear();
    for (const [p10, info] of Object.entries(mirrorObj.phones)) {
      const clean10 = normalizeIndianPhone10Edge(p10);
      if (clean10 && info && info.key) {
        edgePhoneDirectory.set(clean10, Object.assign({ phone10: clean10 }, info));
      }
    }
    edgePhoneMirrorMeta.loadedAt = Date.now();
    edgePhoneMirrorMeta.expiresAt = Date.now() + 300000; // 5-min Edge RAM TTL
  }
  if (mirrorObj.centralPools && typeof mirrorObj.centralPools === "object") {
    edgeCentralPools = mirrorObj.centralPools;
    const activePoolIds = new Set();
    for (const poolList of Object.values(edgeCentralPools)) {
      if (Array.isArray(poolList)) for (const k of poolList) { if (k && k.id) activePoolIds.add(k.id); }
    }
    for (const oldId of Array.from(edgeCentralKeyUsage.keys())) {
      if (!activePoolIds.has(oldId)) edgeCentralKeyUsage.delete(oldId);
    }
    for (const poolList of Object.values(edgeCentralPools)) {
      if (!Array.isArray(poolList)) continue;
      for (const k of poolList) {
        if (k && k.id) {
          const prevLive = edgeCentralKeyUsage.get(k.id) || 0;
          edgeCentralKeyUsage.set(k.id, Math.max(prevLive, Number(k.usage || 0)));
        }
      }
    }
  }
  if (mirrorObj.textplate && typeof mirrorObj.textplate === "object") {
    if (!isPlaceholderTokenEdge(mirrorObj.textplate.apiKey)) {
      edgePhoneMirrorMeta.textplateApiKey = String(mirrorObj.textplate.apiKey).trim();
    }
    if (!isPlaceholderTokenEdge(mirrorObj.textplate.templateId)) {
      edgePhoneMirrorMeta.textplateTemplateId = String(mirrorObj.textplate.templateId).trim();
    }
  }
}

async function ensureEdgePhoneMirror(gasUrl, edgeSecret, ctx, forceRefresh = false) {
  const now = Date.now();
  const isLoaded = edgePhoneMirrorMeta.loadedAt > 0;
  if (!forceRefresh && isLoaded && now < edgePhoneMirrorMeta.expiresAt) {
    // Background stale-while-revalidate if older than 60s so phone table stays ultra-fresh at 0ms latency!
    if ((now - edgePhoneMirrorMeta.loadedAt) > 60000 && ctx && typeof ctx.waitUntil === "function") {
      edgePhoneMirrorMeta.loadedAt = now;
      ctx.waitUntil((async () => {
        try {
          const fresh = await callAppsScriptBackend(gasUrl, { action: "cfEdgePullFullMirror", edgeSecret }, 20000);
          if (fresh && fresh.status === "ok") ingestMirrorPhonesEdge(fresh);
        } catch (_) {}
      })());
    }
    return true;
  }
  const mirror = await callAppsScriptBackend(gasUrl, { action: "cfEdgePullFullMirror", edgeSecret }, 20000);
  if (mirror && mirror.status === "ok") {
    ingestMirrorPhonesEdge(mirror);
    return true;
  }
  return isLoaded;
}

async function lookupRegisteredPhoneFastEdge(gasUrl, edgeSecret, phone10, ctx) {
  const t0 = Date.now();
  // Tier 1: Instant Edge RAM hit (< 2ms)
  if (edgePhoneDirectory.has(phone10)) {
    const entry = edgePhoneDirectory.get(phone10);
    // Keep mirror warm in background
    void ensureEdgePhoneMirror(gasUrl, edgeSecret, ctx, false);
    return { found: true, entry, source: "cloudflare_edge_ram", elapsedMs: Date.now() - t0 };
  }

  // Tier 2: Ensure Edge Mirror has been loaded at least once
  const wasLoadedBefore = edgePhoneMirrorMeta.loadedAt > 0;
  if (!wasLoadedBefore || Date.now() > edgePhoneMirrorMeta.expiresAt) {
    await ensureEdgePhoneMirror(gasUrl, edgeSecret, ctx, true);
    if (edgePhoneDirectory.has(phone10)) {
      return { found: true, entry: edgePhoneDirectory.get(phone10), source: "cloudflare_edge_mirror_warm", elapsedMs: Date.now() - t0 };
    }
    // We JUST pulled the entire sheet from Apps Script moments ago — guaranteed not registered!
    if (edgePhoneMirrorMeta.loadedAt > 0 && (Date.now() - edgePhoneMirrorMeta.loadedAt) < 10000) {
      return { found: false, entry: null, source: "cloudflare_edge_mirror_fresh", elapsedMs: Date.now() - t0 };
    }
  }

  // Tier 3: If mirror is >10s old and number wasn't in RAM, do 1 fast live check on Apps Script
  // so a brand-new user added by Admin 5 seconds ago is never falsely rejected!
  if ((Date.now() - edgePhoneMirrorMeta.loadedAt) >= 10000) {
    const live = await callAppsScriptBackend(gasUrl, {
      action: "checkPhoneRegistered",
      phone: phone10,
      edgeSecret
    }, 15000);
    if (live && live.status === "ok" && live.registered && live.key) {
      const entry = {
        key: live.key,
        row: live.row || 0,
        phone10,
        active: live.active !== false,
        licenceStatus: live.licenceStatus || "active",
        validityActive: live.validityActive !== false,
        validityExpired: !!live.validityExpired,
        expiryDate: live.expiryDate || "",
        userName: live.userName || "",
        supportEmail: live.supportEmail || ""
      };
      edgePhoneDirectory.set(phone10, entry);
      return { found: true, entry, source: "gas_live_verified", elapsedMs: Date.now() - t0 };
    }
  }
  return { found: false, entry: null, source: "cloudflare_edge_ram", elapsedMs: Date.now() - t0 };
}

function generateSecure6DigitOtpEdge() {
  const arr = new Uint32Array(1);
  crypto.getRandomValues(arr);
  return String(100000 + (arr[0] % 900000));
}

function generateNonceEdge() {
  const bytes = new Uint8Array(12);
  crypto.getRandomValues(bytes);
  return Array.from(bytes, b => b.toString(16).padStart(2, "0")).join("");
}

function toBase64UrlEdge(str) {
  return btoa(str).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

function fromBase64UrlEdge(b64) {
  const padded = String(b64 || "").replace(/-/g, "+").replace(/_/g, "/") + "===".slice((String(b64 || "").length + 3) % 4);
  return atob(padded);
}

async function hmacSha256HexEdge(secret, message) {
  const enc = new TextEncoder();
  const key = await crypto.subtle.importKey(
    "raw",
    enc.encode(String(secret)),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"]
  );
  const sig = await crypto.subtle.sign("HMAC", key, enc.encode(String(message)));
  return Array.from(new Uint8Array(sig), b => b.toString(16).padStart(2, "0")).join("");
}

function constantTimeEqualEdge(a, b) {
  const sa = String(a || "");
  const sb = String(b || "");
  if (sa.length !== sb.length) return false;
  let diff = 0;
  for (let i = 0; i < sa.length; i++) {
    diff |= sa.charCodeAt(i) ^ sb.charCodeAt(i);
  }
  return diff === 0;
}

async function createSignedOtpTokenEdge(secret, phone10, licenceKey, otpCode, deviceId) {
  const nonce = generateNonceEdge();
  const expiresAt = Date.now() + OTP_TTL_MS;
  const otpHash = await hmacSha256HexEdge(secret, `otp:${phone10}:${otpCode}:${nonce}:${expiresAt}`);
  const payloadObj = {
    p: phone10,
    k: "",
    d: String(deviceId || ""),
    n: nonce,
    e: expiresAt,
    h: otpHash
  };
  const payloadB64 = toBase64UrlEdge(JSON.stringify(payloadObj));
  const sig = await hmacSha256HexEdge(secret, `tok:${payloadB64}`);
  return { token: `${payloadB64}.${sig}`, nonce, expiresAt };
}

async function verifySignedOtpTokenEdge(secret, token, phone10, otpCode,env=null,purpose="") {
  const parts = String(token || "").split(".");
  if (parts.length !== 2) return { ok: false, reason: "invalid_otp_token", message: "Invalid OTP session. Please request a new OTP." };
  const [payloadB64, providedSig] = parts;
  const expectedSig = await hmacSha256HexEdge(secret, `tok:${payloadB64}`);
  if (!constantTimeEqualEdge(providedSig, expectedSig)) {
    return { ok: false, reason: "invalid_otp_token", message: "Invalid OTP session signature. Please request a new OTP." };
  }
  let payload = null;
  try { payload = JSON.parse(fromBase64UrlEdge(payloadB64)); } catch (_) {}
  if (!payload || !payload.p || !payload.n || !payload.e || !payload.h) {
    return { ok: false, reason: "invalid_otp_token", message: "Corrupted OTP session. Please request a new OTP." };
  }
  if (payload.p !== phone10) {
    return { ok: false, reason: "phone_mismatch", message: "Phone number does not match the OTP request." };
  }
  if (Date.now() > Number(payload.e)) {
    return { ok: false, reason: "otp_expired", message: "OTP expired (5-minute validity). Please tap Resend OTP." };
  }
  if (edgeUsedOtpNonces.has(payload.n)) {
    return { ok: false, reason: "otp_already_used", message: "This OTP was already used. Please request a new OTP." };
  }
  if(purpose&&payload.d!==purpose)return {ok:false,reason:'wrong_device'};
  const computedHash = await hmacSha256HexEdge(secret, `otp:${phone10}:${otpCode}:${payload.n}:${payload.e}`);
  const valid=constantTimeEqualEdge(computedHash,payload.h);
  const nextAttempts=env?await otp283(env,payload,valid):1;
  if(!nextAttempts)return {ok:false,status:'rate_limited',reason:'otp_max_attempts',message:'Request a new OTP.'};
  if(!valid){











    return {
      ok: false,
      reason: "invalid_otp",
      attemptsLeft: Math.max(0, OTP_MAX_ATTEMPTS - nextAttempts),
      message: "Incorrect OTP. Please check the 6-digit code and try again."
    };
  }
  return { ok: true, licenceKey: payload.k, nonce: payload.n, expiresAt: Number(payload.e) };
}

async function sendTextplateOtpEdge(apiKey, templateId, phoneE164, otpCode) {
  const t0 = Date.now();
  const form = new FormData();
  form.append("mobileNumber", phoneE164);
  form.append("templateId", templateId);
  form.append("otpValue", otpCode);
  form.append("expiryValue", "5 minutes");

  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 15000);
  try {
    const resp = await fetch(TEXTPLATE_SEND_SMS_URL, {
      method: "POST",
      headers: {
        "Authorization": `Bearer ${apiKey}`,
        "Accept": "application/json"
      },
      body: form,
      signal: controller.signal
    });
    clearTimeout(timer);
    const elapsedMs = Date.now() - t0;
    const rawText = await resp.text();
    let parsed = null;
    try { parsed = JSON.parse(rawText); } catch (_) {}
    const stLower = String((parsed && parsed.status) || "").toLowerCase();
    const msgLower = String((parsed && (parsed.message || parsed.detail || parsed.error)) || "").toLowerCase();
    const numCode = Number(parsed && (parsed.code || parsed.statusCode));
    const isErrJson = parsed && (
      parsed.success === false ||
      parsed.ok === false ||
      stLower === "error" ||
      stLower === "failed" ||
      stLower === "fail" ||
      stLower === "false" ||
      !!parsed.error ||
      (Number.isFinite(numCode) && numCode >= 400) ||
      /insufficient|expired|low balance|no credit|invalid token|unauthorized|dlt|rejected|failed/i.test(msgLower)
    );
    if (resp.ok && !isErrJson) {
      return { ok: true, httpStatus: resp.status, elapsedMs, data: parsed || rawText };
    }
    const errDetail = (parsed && (parsed.message || parsed.error || parsed.detail)) || rawText.slice(0, 220) || `HTTP ${resp.status}`;
    return { ok: false, httpStatus: resp.status, elapsedMs, errorCode: "TEXTPLATE_API_ERROR", message: `Textplate SMS error: ${errDetail}` };
  } catch (err) {
    clearTimeout(timer);
    return {
      ok: false,
      httpStatus: 504,
      elapsedMs: Date.now() - t0,
      errorCode: "TEXTPLATE_FETCH_ERROR",
      message: `Textplate request failed: ${String((err && err.message) || err)}`
    };
  }
}

async function pushReceipt(env,id,device){
  const secret=getConfiguredEdgeSecret(env);
  if(!secret) throw Error('Missing signing secret');
  const key=await hmacSha256HexEdge(secret,'device:'+device);
  const body=id+'.'+key+'.'+(Date.now()+30*86400000);
  return body+'.'+await hmacSha256HexEdge(secret,'push:'+body);
}
async function recordPushEvent(env,receipt,event){
  const [id,key]=receipt.split('.');
  if(scaleOn(env))return stmt(env.DB,'INSERT OR IGNORE INTO pl_push VALUES(?,?,?,?)',id,event,key,Date.now()).run();
  await env.PL_KV.put('pushstat:'+id+':'+event+':'+key,'1',{expirationTtl:90*86400});
}
async function batchPushCounts(env,pushes){
  const keys=[...new Set(pushes.filter(p=>p.analyticsVersion===1&&p.id).map(p=>p.id))];
  const output=new Map(keys.map(k=>[k,{sent:0,failed:0,delivered:0,clicked:0}]));
  for(let i=0;i<keys.length;i+=30){
    const ids=keys.slice(i,i+30);
    const q=await stmt(env.DB,'SELECT id,kind,count(*) n FROM pl_push WHERE id IN ('+ids.map(()=>'?').join(',')+') GROUP BY id,kind',...ids).all();
    for(const item of q.results){
      const counts=output.get(item.id);
      if(counts&&Object.hasOwn(counts,item.kind))counts[item.kind]=item.n;
    }
  }
  return output;
}
async function pushCounts(env,id){
  let cursor, counts={sent:0,failed:0,delivered:0,clicked:0};
  if(scaleOn(env)){
    for(const r of (await stmt(env.DB,'SELECT kind,COUNT(*) n FROM pl_push WHERE id=? GROUP BY kind',id).all()).results)
      if(Object.hasOwn(counts,r.kind))counts[r.kind]=r.n;
    return counts;
  }
  do {
    const page=await env.PL_KV.list({prefix:'pushstat:'+id+':',cursor});
    for(const key of page.keys){const kind=key.name.split(':')[2];if(Object.hasOwn(counts,kind)) counts[kind]++;}
    cursor=page.list_complete?null:page.cursor;
  }while(cursor);
  return counts;
}
// PocketLeads 10.28.3. No user records or provider credentials in diagnostics.
const scaleOn = env => String(env.PL_SCALE_ENABLED)==='1';
const nightly=()=>new Date().toISOString().slice(0,10);
const stmt=(db,sql,...values)=>db.prepare(sql).bind(...values);
let modeCache=null;
async function scalePolicy(env){
  const day=nightly();
  if(modeCache && modeCache.day===day && Date.now()<modeCache.expires)return modeCache;
  const cfg=await stmt(env.DB,"SELECT v FROM pl_config WHERE k=?", "policy").first();
  const c=JSON.parse(cfg?.v||'{}');
  const paid=c.plan==='paid', budget=paid?Number(c.budget||500000):Math.min(70000,Number(c.budget||70000));
  const stats=await stmt(env.DB,'SELECT kind,n FROM pl_usage WHERE day=?',day).all();
  const totals=Object.fromEntries(stats.results.map(x=>[x.kind,x.n]));
  const estimated=Object.entries(totals).filter(([k])=>k.startsWith('req:')).reduce((a,[,v])=>a+Number(v),0);
  const pressure=!paid&&((totals.observed_writes||0)>=80000||(totals.observed_reads||0)>=4000000||(totals.observed_calls||0)>=80000);
  const high=pressure||estimated>=budget*.80;
  modeCache={day,expires:Date.now()+20000,plan:paid?'paid':'free',budget,estimated,totals,
    manualNative:!!c.nativeOnly,nativeOnly:pressure||estimated>=budget || !!c.nativeOnly,lanes:high?1:2,batch:paid?10:6,parallel:high?1:paid?6:4,syncMinutes:paid?1:3};
  return modeCache;
}
function scaleSample(env,ctx,kind,n=1,rate=16){
  if(!scaleOn(env)||!env.DB||Math.random()>=1/rate)return;
  ctx.waitUntil(stmt(env.DB,'INSERT INTO pl_usage(day,kind,n) VALUES(?,?,?) ON CONFLICT(day,kind) DO UPDATE SET n=n+excluded.n',nightly(),kind,n*rate).run().catch(()=>{}));
}
const scanRates=new Map();
function allowScans(k,policy){
  const now=Date.now(),limit=policy.parallel===1?45:policy.plan==='paid'?210:150;
  let rate=scanRates.get(k);
  if(!rate||rate.until<=now){
    if(scanRates.size>=5000)scanRates.delete(scanRates.keys().next().value);
    rate={until:now+60000,n:0};scanRates.set(k,rate);
  }
  return ++rate.n<=limit;
}
let scanLease;
async function grantEnrich(env,policy,n){
  if(policy.nativeOnly)return false;
  const cap=policy.plan==='paid'?Math.floor(policy.budget*.6):Math.min(30000,Math.floor(policy.budget*.45));
  const minute=Math.floor(Date.now()/60000);
  const key=[policy.day,minute,policy.plan,cap].join('/');
  if(scanLease?.key!==key)scanLease={key,left:0};
  const lease=scanLease;
  const acquire=async()=>{
    const block=Math.min(16,cap);
    // Reserve blocks centrally so independently running Workers share a ceiling.
    const grant=await stmt(env.DB,`INSERT INTO pl_usage(day,kind,n) VALUES(?,'minute',?)
      ON CONFLICT(day,kind) DO UPDATE SET n=n+excluded.n WHERE n+excluded.n<=? RETURNING n`,
      policy.day+'T'+minute,block,policy.plan==='paid'?12000:3600).first();
    if(!grant)return false;
    const row=await stmt(env.DB,"INSERT INTO pl_usage(day,kind,n) VALUES(?,'edgeLease',?) ON CONFLICT(day,kind) DO UPDATE SET n=n+excluded.n WHERE n+excluded.n<=? RETURNING n",nightly(),block,cap).first();
    if(!row)return false;
    if(Math.floor(Date.now()/60000)!==minute)return false;
    lease.left+=block;return true;
  };
  while(!lease.left){
    if(!lease.pending)lease.pending=acquire().finally(()=>lease.pending=null);
    if(!await lease.pending)return false;
  }
  lease.left--;return true;
}
async function importWallets(env,users,stamp=Date.now()){
  if(!scaleOn(env))return;
  const updates=[];
  for(const [key,u] of Object.entries(users||{})){
    const k=normalizeLicenceKey(key),phone=normalizeIndianPhone10Edge(u.phone||k);
    const unlimited=u.unlimited||u.availableCredit==='unlimited';
    const balance=unlimited?0:Number(u.availableCredit),applied=Number(u.plSettled||0);
    const rev=Number(u.plRev||0),net=Number(u.plNet||0);
    if(!k||!phone||!Number.isSafeInteger(balance)||balance<0||!Number.isSafeInteger(applied)||applied<0||
      !Number.isSafeInteger(rev)||rev<0||!Number.isSafeInteger(net))continue;
    const profile=JSON.stringify({name:u.userName,expiry:u.expiryDate,plan:u.plan,status:u.licenceStatus,scraping:u.scraping,rev,net});
    const active=Number(u.active!==false&&u.validityActive!==false&&!u.validityExpired&&!/^(inactive|banned|deleted)$/i.test(String(u.licenceStatus||'')));
    // Only new wallets take the opening Sheet balance. Later snapshots carry a cumulative adjustment.
    const oldRev="COALESCE(json_extract(profile,'$.rev'),0)",oldNet="COALESCE(json_extract(profile,'$.net'),0)";
    const next="balance+?10-"+oldNet;
    updates.push(stmt(env.DB,`INSERT INTO pl_accounts(k,phone,enabled,unlimited,balance,spent,applied,stamp,profile)
      VALUES(?1,?2,?3,?4,?5,?6,?6,?7,?8) ON CONFLICT(k) DO UPDATE SET
      enabled=excluded.enabled,balance=${next},profile=excluded.profile,stamp=excluded.stamp,
      dirty=CASE WHEN spent<>excluded.applied OR ${next}<>excluded.balance OR unlimited<>excluded.unlimited THEN 1 ELSE dirty END
      WHERE phone=excluded.phone AND (lower(coalesce(json_extract(excluded.profile,'$.status'),'')) IN ('inactive','disabled','suspended','blocked','deleted','banned') OR NOT EXISTS (SELECT 1 FROM pl_pay22 WHERE k=excluded.k AND kind='annual' AND paid IS NOT NULL AND mirrored=0)) AND excluded.stamp>=stamp AND excluded.applied<=spent
      AND (?9>${oldRev} OR (?9=${oldRev} AND ?10=${oldNet}))
      AND ${next} BETWEEN 0 AND 9007199254740991
      AND (profile<>excluded.profile OR enabled<>excluded.enabled OR
       (dirty=0 AND (balance<>excluded.balance OR unlimited<>excluded.unlimited OR spent<>excluded.applied)))`,
       k,phone,active,Number(!!unlimited),balance,applied,stamp,profile,rev,net));
  }
  for(let i=0;i<updates.length;i+=40)await env.DB.batch(updates.slice(i,i+40));
}
async function wallet(env,k){
  return stmt(env.DB,'SELECT * FROM pl_accounts WHERE k=?',k).first();
}
function setWallet(out,a){
  if(!a||!out)return out;
  const v=a.unlimited?'unlimited':a.balance;
  for(const t of [out,out.account,out.snapshot])if(t && typeof t==='object'){
    t.availableCredit=t.structuredCredit=t.googleMapsCredit=v;
    if(t.route)t.route.licenceCreditRemaining=v;
  }
  return out;
}
function sessionEntry15(lock,device,token){
  const id=String(device||'').trim(), session=String(token||'').trim();
  if(!id||!session)return false;
  for(const d of [...(lock?.mobile||[]),...(lock?.pc||[])]){
    if(d?.deviceId!==id)continue;
    if(d.sessionToken===session)return d;
    if(d.sibling?.sessionToken===session)return d.sibling;
  }
  return null;
}
function boundSession(lock,device,token){
  return !!sessionEntry15(lock,device,token);
}
async function scaleGuard(env,k,dev,token,settling=false){
  const a=await wallet(env,k);
  if(!a || !dev || !token)return null;
  const ban=await getBannedRegistryEdge(env);
  if(!settling&&(!active18(a,env)||ban.phones.includes(a.phone)||ban.devices.includes(dev)))return null;
  const lock=await getDeviceLockRecordEdge(env,a.phone);
  if(!await valid18(env,a.phone,dev,token,lock))return null;
  if(!settling)env.verifiedSession={key:k,device:dev,token,rev:lock.__rev||0,account:a};
  return a;
}
// A hold does not alter the balance. The two settlement writes run in one D1 transaction.
function pushTime15(item){
  const raw=item.scheduledAt||item.createdAt;
  return Number.isFinite(Date.parse(raw))?Date.parse(raw):0;
}
async function expireReceipts15(db,now){
  const cutoff=now-365*86400000;
  const due='SELECT id FROM pl_receipts WHERE settled<? ORDER BY settled,id LIMIT 500';
  const res=await db.batch([
    stmt(db,'INSERT INTO pl_retired_ids(id) '+due,cutoff),
    stmt(db,'DELETE FROM pl_receipts WHERE id IN ('+due+')',cutoff)
  ]);
  return res[1].meta.changes;
}
async function archiveSettled(db,now){
  // Identical ordered selections inside one atomic batch. A receipt conflict rolls back both statements.
  const due=' FROM pl_events WHERE settled IS NOT NULL AND settled<? ORDER BY settled,id LIMIT 500';
  const cutoff=now-30*86400000;
  const result=await db.batch([
    stmt(db,'INSERT INTO pl_receipts(id,k,device,qty,created,settled,saved,debit) SELECT id,k,device,qty,created,settled,saved,debit'+due,cutoff),
    stmt(db,"DELETE FROM pl_config WHERE k IN (SELECT 'seen19:'||k||':'||substr(id,9,24)||':'||id"+due+")",cutoff),
    stmt(db,'DELETE FROM pl_events WHERE id IN (SELECT id'+due+')',cutoff)
  ]);
  return result[0].meta.changes||0;
}
async function rememberSchedule(db,snapshot,now){
  if(!db||!snapshot||!Number.isSafeInteger(snapshot.rev)||!Array.isArray(snapshot.items))return false;
  const items=snapshot.items.filter(x=>x&&typeof x.id==='string'&&Number.isFinite(x.at));
  await stmt(db,`INSERT INTO pl_schedule VALUES(1,?,?,?) ON CONFLICT(singleton) DO UPDATE SET
    rev=excluded.rev,checked=excluded.checked,items=excluded.items WHERE excluded.rev>=pl_schedule.rev`,
    snapshot.rev,now,JSON.stringify(items)).run();
  return true;
}
async function scheduledFeed(env,gasUrl,edgeSecret,now,load=callAppsScriptBackend,send=dispatchFcmPushEdge){
  const db=env.DB;
  let ready=false;
  if(db){
    try{
      const row=await db.prepare('SELECT * FROM pl_schedule WHERE singleton=1').first();
      ready=true;
      if(row&&now-row.checked<1800000){
        const due=JSON.parse(row.items).filter(x=>x.at<=now&&now-x.at<21600000);
        if(!due.length)return;
        const ids=due.map(x=>x.id);
        const claimed=await stmt(db,'SELECT count(*) n FROM pl_dispatch WHERE id IN ('+ids.map(()=>'?').join(',')+')',...ids).first();
        if(claimed.n===ids.length)return;
      }
    }catch(e){if(ready)throw e;console.warn('Schedule migration pending');}
  }
  // Confirm current status, recipient and payload before dispatch, including cancelled items.
  const feed=await load(gasUrl,{action:'getPhonePush',edgeSecret,scheduleIndex:true},15000);
  if(!Array.isArray(feed?.pushes))return;
  if(ready)await rememberSchedule(db,feed.scheduleIndex,now);
  const old=await kvGetJson(env,'fcm_cron_sent_v1')||{};
  let changed=false;
  for(const p of feed.pushes){
    const at=Date.parse(p?.scheduledAt);
    if(!p?.id||p.active===false||!Number.isFinite(at)||at>now||now-at>=21600000)continue;
    if(ready){
      const lock=await stmt(db,'INSERT OR IGNORE INTO pl_dispatch VALUES(?,?,?)',p.id,now,old[p.id]?'legacy':'sending').run();
      if(!lock.meta.changes)continue;
    }
    if(old[p.id])continue;
    let r;
    try{r=await send(env,p);}catch(_){r={error:true};}
    if(!r?.configured&&!r?.error&&!r?.sent){
      if(ready)await stmt(db,"DELETE FROM pl_dispatch WHERE id=? AND state='sending'",p.id).run();
      continue;
    }
    if(ready)await stmt(db,'UPDATE pl_dispatch SET state=? WHERE id=?',r?.error?'unknown':r?.failed?'partial':'sent',p.id).run();
    if(r?.configured&&!r.error){old[p.id]=now;changed=true;}
  }
  if(changed)await kvPutJson(env,'fcm_cron_sent_v1',Object.fromEntries(Object.entries(old).filter(([,v])=>now-v<604800000)),604800);
}

function day22(ms){return Math.floor((ms+19800000)/86400000)*86400000-19800000}
async function scaleCredit(env,k,device,p,verifiedWallet){
  const db=env.DB, now=Date.now(),id=String(p.eventId||'');
  if(id.startsWith("probe:")||!id||id.length>240)return {status:'invalid'};
  const ttl=now+20*60000;
  if(p.action==='reserve'){
    const qty=p.qty;
    if(!Number.isSafeInteger(qty)||qty<1||qty>50000)return {status:'invalid'};
    const inserted=await stmt(db,`INSERT OR IGNORE INTO pl_events(id,k,device,qty,until_ms,created)
      SELECT ?,k,?,?,?,? FROM pl_accounts WHERE k=? AND enabled=1 AND
      ?+(SELECT coalesce(sum(CASE WHEN settled IS NOT NULL THEN saved WHEN until_ms>? THEN qty ELSE 0 END),0) FROM pl_events WHERE k=? AND created>=? AND created<? AND id NOT LIKE 'probe:%')<=6000 AND
      (unlimited=1 OR balance>=?+(SELECT COALESCE(SUM(qty),0) FROM pl_events WHERE k=? AND settled IS NULL AND until_ms>?)) RETURNING *`,
      id,device,qty,ttl,now,k,qty,now,k,day22(now),day22(now)+86400000,qty,k,now).first();
    const e=inserted||await stmt(db,'SELECT * FROM pl_events WHERE id=?',id).first();
    if(!e){
      if(await stmt(db,'SELECT 1 FROM pl_receipts WHERE id=?',id).first())return {status:'conflict'};
      const usage=await stmt(db,"SELECT coalesce(sum(CASE WHEN settled IS NOT NULL THEN saved WHEN until_ms>? THEN qty ELSE 0 END),0) used FROM pl_events WHERE k=? AND created>=? AND id NOT LIKE 'probe:%'",now,k,day22(now)).first();
      if(usage.used+qty>6000)return {status:'daily_limit',remaining:Math.max(0,6000-usage.used),message:'Daily limit: 6,000 leads. Try a smaller batch or resume after midnight IST.'};
      return {status:'credits_exhausted',message:'Insufficient available credit or another device has reserved it.'};
    }
    if(e.k!==k||e.device!==device||e.qty!==qty||e.settled!==null||e.until_ms<=now)return {status:'conflict'};
    return {status:'ok',expires:e.until_ms};
  }
  const saved=p.saved;
  if(!Number.isSafeInteger(saved)||saved<0||saved>50000)return {status:'invalid'};
  const e=await stmt(db,'SELECT * FROM pl_events WHERE id=?',id).first();
  if(!e){
    const receipt=await stmt(db,'SELECT * FROM pl_receipts WHERE id=?',id).first();
    if(!receipt||receipt.device!==device||receipt.k!==k||receipt.saved!==saved)return {status:'conflict'};
    return setWallet({status:'ok',account:{},duplicateEvent:true,creditDeducted:0,confirmed:receipt.debit,serverAccounted:true},await wallet(env,k));
  }
  if(e.device!==device||e.k!==k||saved>e.qty)return {status:'conflict'};
  const account=verifiedWallet||await wallet(env,k);
  const debit=account.unlimited?0:saved;
  const track=!!p.prefix19 && saved>0;
  // Keep the overlap check inside the same D1 transaction as the wallet update.
  const guard=track?` AND NOT EXISTS(SELECT 1 FROM pl_config b, json_each(b.v) j
      WHERE b.k>=? AND b.k<? AND j.value IN (SELECT value FROM json_each(?)))`:'';
  const guardArgs=track?[p.prefix19,p.prefix19+'~',p.unique19]:[];
  const results=await db.batch([
    stmt(db,`UPDATE pl_events SET saved=?,debit=?,settled=? WHERE id=? AND k=? AND settled IS NULL AND
      (?<=until_ms OR ?+(SELECT coalesce(sum(CASE WHEN settled IS NOT NULL THEN saved WHEN until_ms>? THEN qty ELSE 0 END),0) FROM pl_events WHERE k=? AND created>=? AND created<? AND id<>? AND id NOT LIKE 'probe:%')<=6000) AND
      EXISTS(SELECT 1 FROM pl_accounts WHERE k=? AND unlimited=? AND balance>=?
      AND (?=0 OR ?>? OR balance>=?+(SELECT COALESCE(SUM(qty),0) FROM pl_events WHERE k=? AND settled IS NULL AND until_ms>?)))${guard}`,
      saved,debit,now,id,k,now,saved,now,k,day22(e.created),day22(e.created)+86400000,id,k,account.unlimited,debit,debit,e.until_ms,now,debit,k,now,...guardArgs),
    stmt(db,'SELECT saved,debit,settled FROM pl_events WHERE id=?',id),
    stmt(db,'SELECT balance,unlimited FROM pl_accounts WHERE k=?',k),
    ...(track?[stmt(db,`INSERT OR IGNORE INTO pl_config(k,v)
       SELECT ?,? FROM pl_events WHERE id=? AND settled IS NOT NULL AND saved=?`,p.prefix19+id,p.unique19,id,saved),
       stmt(db,'SELECT v FROM pl_config WHERE k=?',p.prefix19+id)]:[])
  ]);
  if(track&&results[4].results[0]?.v!==p.unique19)return {status:'conflict',message:'Result already saved or receipt changed.'};
  if(results[0].meta.changes&&debit)await stmt(db,'UPDATE pl_config SET v=MAX(0,CAST(v AS INTEGER)-?) WHERE k=?',5*debit,window283(k)).run();
  const done=results[1].results[0],a=results[2].results[0];
  if(!done||done.settled===null||done.saved!==saved)return {status:'conflict',message:'Credit reconciliation required'};
  const dup=results[0].meta.changes===0;
  edgeLiveCredits.set(k,a.unlimited?UNLIMITED_USAGE_LIMIT:a.balance);
  return setWallet({status:'ok',account:{},duplicateEvent:dup,creditDeducted:dup?0:done.debit,confirmed:done.debit,serverAccounted:true},a);
}
async function scaleSync(env,gasUrl,edgeSecret){
  const now=Date.now(),db=env.DB;
  const due=(await stmt(db,'SELECT k,spent,balance,unlimited,profile FROM pl_accounts WHERE dirty=1 AND next_sync<=? ORDER BY next_sync LIMIT 35',now).all()).results.map(({profile,...x})=>{const p=JSON.parse(profile);return {...x,rev:p.rev||0,net:p.net||0};});
  if(!due.length)return 0;
  await db.batch(due.map(x=>stmt(db,'UPDATE pl_accounts SET next_sync=? WHERE k=?',now+120000,x.k)));
  const res=await callAppsScriptBackend(gasUrl,{action:'plLedgerSync',mirror:2,edgeSecret,due},25000);
  if(res?.status!=='ok'||!Array.isArray(res.done))throw Error('Sheet sync pending');
  const updates=[];
  for(const row of res.done){
    const sent=due.find(x=>x.k===row.k);
    if(!sent||sent.spent!==row.spent||sent.balance!==row.balance||sent.rev!==row.rev||sent.net!==row.net)continue;
    updates.push(stmt(db,`UPDATE pl_accounts SET applied=?,dirty=CASE WHEN spent>? OR balance<>? OR
      COALESCE(json_extract(profile,'$.rev'),0)<>? THEN 1 ELSE 0 END,
      next_sync=0 WHERE k=? AND applied<=?`,row.spent,row.spent,row.balance,row.rev,row.k,row.spent));
  }
  if(updates.length){
    await db.batch(updates);
    try{await stmt(db,"INSERT OR REPLACE INTO pl_config(k,v) VALUES('health_sync',?)",String(Date.now())).run();}catch{}
  }
  return updates.length;
}
async function scaleAdmin(env,p,action,master,gasUrl,edgeSecret){
  if(!master)return jsonResponse({status:'denied'},403);
  if(!scaleOn(env)||!env.DB)return jsonResponse({status:'ok',active:false});
  if(action==='superadminscaleupdate'){
    if(!['free','paid'].includes(p.plan))return jsonResponse({status:'invalid'},400);
    const budget=Number(p.budget);
    if(!Number.isSafeInteger(budget)||budget<1000||budget>(p.plan==='paid'?10000000:70000))return jsonResponse({status:'invalid',message:'Check request budget'},400);
    await stmt(env.DB,"INSERT OR REPLACE INTO pl_config(k,v) VALUES('policy',?)",JSON.stringify({plan:p.plan,budget,nativeOnly:p.nativeOnly===true})).run();
  }
  if(action==='superadminscalesync'){
    const deadline=Date.now()+6000;
    for(let round=0;round<3 && Date.now()<deadline;round++){
      if(await scaleSync(env,gasUrl,edgeSecret)!==35)break;
    }
  }
  modeCache=null;
  const policy=await scalePolicy(env);
  const [accounts,events,partners,last]=await env.DB.batch([
    env.DB.prepare('SELECT COUNT(*) users, SUM(dirty) pending,SUM(spent-applied) outstanding FROM pl_accounts'),
    stmt(env.DB,'SELECT COUNT(DISTINCT CASE WHEN created>? THEN k END) active,SUM(CASE WHEN settled IS NULL AND until_ms>? THEN 1 ELSE 0 END) holds,SUM(CASE WHEN settled IS NULL AND until_ms<=? THEN 1 ELSE 0 END) expired,SUM(saved) leads FROM pl_events WHERE created>=?',Date.now()-120000,Date.now(),Date.now(),Date.parse(nightly())),
    env.DB.prepare('SELECT COUNT(*) partners FROM pl_partners WHERE slots>0'),
    env.DB.prepare("SELECT v FROM pl_config WHERE k='health_sync'")
  ]);
  return jsonResponse({status:'ok',active:true,policy,stats:{...accounts.results[0],...events.results[0],...partners.results[0],lastSync:Number(last.results[0]?.v)||null,dbBytes:accounts.meta?.size_after||null}});
}
async function scaleLockWrite(env,k,rec){
  const {__rev,...doc}=rec;
  const result=await stmt(env.DB,`INSERT INTO pl_devices(k,doc,rev) VALUES(?,?,1)
    ON CONFLICT(k) DO UPDATE SET doc=excluded.doc,rev=rev+1 WHERE rev=?`,k,JSON.stringify(doc),__rev||0).run();
  if(!result.meta.changes)throw Error('Device changed concurrently. Sign in again.');
}
async function scaleDevices(env){
  if(!scaleOn(env))return (await kvGetJson(env,'push_devices_v1'))||{};
  const records=await env.DB.prepare('SELECT id,doc FROM pl_push_devices').all();
  return Object.fromEntries(records.results.map(r=>[r.id,JSON.parse(r.doc)]));
}
async function scaleRegister(env,id,entry){
  if(!entry)return stmt(env.DB,'DELETE FROM pl_push_devices WHERE id=?',id).run();
  return env.DB.batch([
    stmt(env.DB,"DELETE FROM pl_push_devices WHERE id<>? AND ?<>'' AND json_extract(doc,'$.fcmToken')=?",id,entry.fcmToken,entry.fcmToken),
    stmt(env.DB,'INSERT OR REPLACE INTO pl_push_devices(id,doc) VALUES(?,?)',id,JSON.stringify(entry))
  ]);
}
async function scalePartners(env,users){
  await init22(env.DB);
  const now=Date.now();
  for(let i=0;i<users.length;i+=40){
    const group=users.slice(i,i+40);
    await env.DB.batch(group.map(u=>stmt(env.DB,`INSERT INTO pl_partners VALUES(?,?,?,?,?,?)
      ON CONFLICT(phone) DO UPDATE SET parent=excluded.parent,slots=excluded.slots,sold=excluded.sold,creator=excluded.creator,stamp=excluded.stamp
      WHERE (parent<>excluded.parent OR slots<>excluded.slots OR sold<>excluded.sold OR creator<>excluded.creator) AND NOT EXISTS(SELECT 1 FROM pl_pay22 WHERE phone=excluded.phone AND kind='slots' AND paid IS NOT NULL AND mirrored=0)`,
      String(u.phone10),String(u.partnerPhone||''),Number(u.partnerTotalSlots||0),Number(u.partnerUsedSlots||0),String(u.createdBy||''),now)));
  }
}

async function migratePushDevices(env){
          if(!await env.DB.prepare("SELECT v FROM pl_config WHERE k='push_import'").first()){
            const old=await env.PL_KV.get('push_devices_v1','json')||{};
            const entries=Object.entries(old).map(([id,d])=>[id,JSON.stringify(d)]);
            for(let i=0;i<entries.length;i+=100){
              await stmt(env.DB,"INSERT OR IGNORE INTO pl_push_devices SELECT json_extract(value,'$[0]'),json_extract(value,'$[1]') FROM json_each(?)",JSON.stringify(entries.slice(i,i+100))).run();
            }
            await env.DB.prepare("INSERT OR IGNORE INTO pl_config VALUES('push_import','1')").run();
          }
}
// Easy Setup is disabled in manual uploads. CI injects a short-lived digest, never a CF API credential.
const setupProof='__PL_INSTALL_DIGEST__';
const setupUntil=Number('__PL_INSTALL_UNTIL__');
const paymentDDL22=[
 'CREATE TABLE IF NOT EXISTS pl_pay22(id TEXT PRIMARY KEY,k TEXT NOT NULL,phone TEXT NOT NULL,kind TEXT NOT NULL,qty INTEGER NOT NULL,amount INTEGER NOT NULL,created INTEGER NOT NULL,pid TEXT UNIQUE,paid INTEGER,expiry TEXT,claim TEXT,mirrored INTEGER DEFAULT 0,attempt INTEGER DEFAULT 0)',
 'CREATE INDEX IF NOT EXISTS pl_pay22_due ON pl_pay22(mirrored,attempt,paid)',
 'CREATE INDEX IF NOT EXISTS pl_pay22_owner ON pl_pay22(k,created)'
];
const setupDDL=["CREATE TABLE IF NOT EXISTS users (\n  phone10 TEXT PRIMARY KEY,\n  name TEXT DEFAULT '',\n  email TEXT DEFAULT '',\n  role TEXT DEFAULT 'user',\n  status TEXT DEFAULT 'active',\n  credits INTEGER DEFAULT 0,\n  unlimited INTEGER DEFAULT 0,\n  expires_at TEXT DEFAULT '',\n  api_mode TEXT DEFAULT 'central',\n  partner_phone TEXT DEFAULT '',\n  updated_at TEXT DEFAULT CURRENT_TIMESTAMP\n)","CREATE TABLE IF NOT EXISTS credit_ledger (\n  id INTEGER PRIMARY KEY AUTOINCREMENT,\n  phone10 TEXT NOT NULL,\n  delta INTEGER NOT NULL,\n  reason TEXT DEFAULT '',\n  ref_id TEXT DEFAULT '',\n  created_at TEXT DEFAULT CURRENT_TIMESTAMP\n)","CREATE INDEX IF NOT EXISTS idx_credit_ledger_phone ON credit_ledger(phone10, created_at)","CREATE TABLE IF NOT EXISTS partner_slots (\n  partner_phone TEXT PRIMARY KEY,\n  partner_name TEXT DEFAULT '',\n  slots_available INTEGER DEFAULT 0,\n  slots_sold INTEGER DEFAULT 0,\n  updated_at TEXT DEFAULT CURRENT_TIMESTAMP\n)","CREATE TABLE IF NOT EXISTS pending_manual_fulfillment (\n  payment_id TEXT PRIMARY KEY,\n  amount_paise INTEGER NOT NULL,\n  buyer_phone TEXT DEFAULT '',\n  buyer_email TEXT DEFAULT '',\n  reason TEXT NOT NULL,\n  notes_json TEXT DEFAULT '{}',\n  resolved INTEGER DEFAULT 0,\n  created_at TEXT DEFAULT CURRENT_TIMESTAMP\n)","CREATE TABLE IF NOT EXISTS pl_accounts(\n k TEXT PRIMARY KEY, phone TEXT NOT NULL, enabled INTEGER NOT NULL, unlimited INTEGER NOT NULL,\n balance INTEGER NOT NULL CHECK(balance>=0), spent INTEGER NOT NULL DEFAULT 0, applied INTEGER NOT NULL DEFAULT 0,\n stamp INTEGER NOT NULL, profile TEXT NOT NULL, dirty INTEGER NOT NULL DEFAULT 0, next_sync INTEGER NOT NULL DEFAULT 0)","CREATE INDEX IF NOT EXISTS pl_due ON pl_accounts(dirty,next_sync)","CREATE TABLE IF NOT EXISTS pl_events(\n id TEXT PRIMARY KEY,k TEXT NOT NULL,device TEXT NOT NULL,qty INTEGER NOT NULL,\n until_ms INTEGER NOT NULL,created INTEGER NOT NULL,settled INTEGER,saved INTEGER,debit INTEGER,\n CHECK(qty BETWEEN 0 AND 50000),CHECK(debit BETWEEN 0 AND saved),CHECK(saved BETWEEN 0 AND qty))","CREATE INDEX IF NOT EXISTS pl_window ON pl_events(k,until_ms)","CREATE TABLE IF NOT EXISTS pl_api_cache(id TEXT PRIMARY KEY,expires INTEGER NOT NULL,payload TEXT NOT NULL) WITHOUT ROWID","CREATE INDEX IF NOT EXISTS pl_api_expiry ON pl_api_cache(expires)","CREATE TABLE IF NOT EXISTS pl_devices(k TEXT PRIMARY KEY,rev INTEGER NOT NULL,doc TEXT NOT NULL)","CREATE TABLE IF NOT EXISTS pl_push(id TEXT,kind TEXT,device TEXT,ts INTEGER NOT NULL,PRIMARY KEY(id,kind,device)) WITHOUT ROWID","CREATE TABLE IF NOT EXISTS pl_config(k TEXT PRIMARY KEY,v TEXT NOT NULL)","CREATE TABLE IF NOT EXISTS pl_usage(day TEXT,kind TEXT,n INTEGER NOT NULL,PRIMARY KEY(day,kind)) WITHOUT ROWID","CREATE TABLE IF NOT EXISTS pl_partners(phone TEXT PRIMARY KEY,parent TEXT,slots INTEGER,sold INTEGER,creator TEXT,stamp INTEGER)","CREATE TABLE IF NOT EXISTS pl_push_devices(id TEXT PRIMARY KEY,doc TEXT NOT NULL)","CREATE INDEX IF NOT EXISTS pl_by_date ON pl_events(created)","CREATE INDEX IF NOT EXISTS pl_phone ON pl_accounts(phone)","CREATE TABLE IF NOT EXISTS pl_slots(id TEXT PRIMARY KEY,until_ms INTEGER NOT NULL)","CREATE TABLE IF NOT EXISTS pl_receipts(\n id TEXT PRIMARY KEY,k TEXT NOT NULL,device TEXT NOT NULL,qty INTEGER NOT NULL,\n created INTEGER NOT NULL,settled INTEGER NOT NULL,saved INTEGER NOT NULL,debit INTEGER NOT NULL\n) WITHOUT ROWID","CREATE INDEX IF NOT EXISTS pl_settled_date ON pl_events(settled,id) WHERE settled IS NOT NULL","CREATE TABLE IF NOT EXISTS pl_schedule(singleton INTEGER PRIMARY KEY, rev INTEGER NOT NULL,checked INTEGER NOT NULL,items TEXT NOT NULL)","CREATE TABLE IF NOT EXISTS pl_dispatch(id TEXT PRIMARY KEY, claimed INTEGER NOT NULL,state TEXT NOT NULL) WITHOUT ROWID","CREATE INDEX IF NOT EXISTS pl_dispatch_date ON pl_dispatch(claimed)","CREATE TRIGGER IF NOT EXISTS pl_receipt_guard BEFORE INSERT ON pl_events\nWHEN EXISTS(SELECT 1 FROM pl_receipts WHERE id=NEW.id)\nBEGIN\n SELECT RAISE(IGNORE);\nEND","CREATE TRIGGER IF NOT EXISTS pl_on_settle AFTER UPDATE OF settled ON pl_events\nWHEN OLD.settled IS NULL AND NEW.settled IS NOT NULL\nBEGIN\n UPDATE pl_accounts SET balance=balance-NEW.debit,spent=spent+NEW.debit,dirty=1 WHERE k=NEW.k;\nEND","CREATE TABLE IF NOT EXISTS pl_retired_ids(id TEXT PRIMARY KEY) WITHOUT ROWID;","CREATE INDEX IF NOT EXISTS pl_receipt_age ON pl_receipts(settled,id);","CREATE TRIGGER IF NOT EXISTS pl_retired_guard BEFORE INSERT ON pl_events WHEN EXISTS(SELECT 1 FROM pl_retired_ids WHERE id=NEW.id) BEGIN SELECT RAISE(IGNORE); END;"];
setupDDL.push('CREATE INDEX IF NOT EXISTS pl_day22 ON pl_events(k,created)',...paymentDDL22);
async function easyRequest(request,env,gasUrl,edgeSecret){
  if(request.method!=='POST'||!(Date.now()<setupUntil))return jsonResponse({status:'denied'},403);
  const token=request.headers.get('X-PL-Install')||'';
  if(!/^[a-f0-9]{64}$/.test(token))return jsonResponse({status:'denied'},403);
  const digest=Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',new TextEncoder().encode(token))),b=>b.toString(16).padStart(2,'0')).join('');
  if(!timingSafeEqualEdge(digest,setupProof))return jsonResponse({status:'denied'},403);
  try{
    const pull=()=>callAppsScriptBackend(gasUrl,{action:'plEasyPull',edgeSecret},40000);
    return jsonResponse(await easyInstall(env,pull,request.headers.get('X-PL-Phase')!=='setup'));
  }catch(e){
    const code=String(e.message||'');
    return jsonResponse({status:'error',issue:/^[A-Z_0-9]{3,64}$/.test(code)?code:'SETUP_CHECK_FAILED'},409);
  }
}
function easyWallets(data){
  if(data?.status!=='ok'||data.easyVersion!==2||!Array.isArray(data.users))
    throw Error(data?.issue||'CHECK_APPS_SCRIPT_DEPLOYMENT');
  if(!data.users.length)throw Error('EMPTY_SHEET');
  const seen=new Set(),phones=new Set(),accounts=[];
  for(const u of data.users){
    const k=normalizeLicenceKey(u.key),phone=normalizeIndianPhone10Edge(u.phone);
    if(!k||k!==u.key||!phone||phone!==u.phone||seen.has(k)||phones.has(phone))throw Error('CHECK_KEYS_AND_PHONES');
    seen.add(k);phones.add(phone);
    const unlimited=u.availableCredit==='unlimited',balance=unlimited?0:u.availableCredit;
    if(unlimited!==u.unlimited||!Number.isSafeInteger(balance)||balance<0||!Number.isSafeInteger(u.plSettled)||u.plSettled<0)throw Error('CHECK_CREDITS');
    const enabled=Number(u.active===true&&u.validityActive!==false&&!u.validityExpired&&!/^(inactive|banned|deleted)$/i.test(String(u.licenceStatus||'')));
    const rev=u.plRev??0,net=u.plNet??0;
    if(!Number.isSafeInteger(rev)||rev<0||!Number.isSafeInteger(net))throw Error('CHECK_ADJUSTMENTS');
    const profile=JSON.stringify({name:u.userName,expiry:u.expiryDate,plan:u.plan,status:u.licenceStatus,scraping:u.scraping,rev,net});
    accounts.push([k,phone,enabled,Number(unlimited),balance,u.plSettled,profile]);
  }
  return accounts.sort((a,b)=>a[0]<b[0]?-1:a[0]>b[0]?1:0);
}
async function easyInstall(env,pull,verify=false){
  const db=env.DB,active=scaleOn(env);
  if(!db||!env.PL_KV||getConfiguredEdgeSecret(env).length<8)throw Error('CHECK_EXISTING_BINDINGS');
  const idle=async()=>{
    const [q,dlq]=await Promise.all(['pl_pending_write_queue_v1','batch_dlq_v1'].map(k=>env.PL_KV.get(k,'json')));
    if(edgeWriteQueue.length||[q,dlq].some(x=>x!=null&&(!Array.isArray(x)||x.length)))throw Error('PENDING_KV_SYNC');
  };
  await idle();
  const rows=easyWallets(await pull());
  const schema=async()=>new Map((await db.prepare("SELECT name,sql FROM sqlite_master WHERE type IN ('table','trigger','index')").all()).results.map(x=>[x.name,x.sql]));
  const before=await schema();
  if(!before.has('pl_accounts')&&[...before.keys()].some(k=>!k.startsWith('_cf_')&&!k.startsWith('sqlite_')&&!['pl_config','users','credit_ledger','partner_slots','pending_manual_fulfillment','idx_credit_ledger_phone'].includes(k)))throw Error('CHECK_DB_IDENTITY');
  if(active&&!before.has('pl_accounts'))throw Error('ACTIVE_DB_MISSING_ACCOUNTS');
  if(!verify)await db.batch(setupDDL.map(sql=>db.prepare(sql)));
  const after=await schema(),norm=s=>String(s).toLowerCase().replace(/if not exists|[\s;"`]/g,'');
  for(const sql of setupDDL){
    const name=sql.match(/if not exists\s+(\w+)/i)?.[1];
    if(!after.has(name)||(/^CREATE TRIGGER/i.test(sql)&&norm(after.get(name))!==norm(sql)))throw Error('CHECK_SCHEMA');
  }
  const check=async allowEmpty=>{
    const stored=(await db.prepare('SELECT k,phone,balance,unlimited,enabled,spent,applied,dirty,profile FROM pl_accounts').all()).results;
    const open=await stmt(db,'SELECT 1 FROM pl_events WHERE settled IS NULL AND until_ms>? LIMIT 1',Date.now()).first();
    if(open||stored.some(a=>a.dirty||a.spent!==a.applied))throw Error('PENDING_D1_SYNC');
    if(!stored.length&&allowEmpty){
      if(await db.prepare('SELECT 1 FROM pl_events UNION ALL SELECT 1 FROM pl_receipts LIMIT 1').first())throw Error('EXISTING_LEDGER');
      return false;
    }
    if(stored.length!==rows.length)throw Error('ACCOUNT_COUNT_MISMATCH');
    const actual=new Map(stored.map(x=>[x.k,x]));
    for(const [k,p,e,u,b,a,prof] of rows){
      const x=actual.get(k);
      if(!x||(JSON.parse(x.profile).rev||0)!==JSON.parse(prof).rev||(JSON.parse(x.profile).net||0)!==JSON.parse(prof).net||x.phone!==p||x.enabled!==e||x.unlimited!==u||x.balance!==b||x.applied!==a)throw Error('EXISTING_BALANCE_OR_STATUS_MISMATCH');
    }
    return true;
  };
  const exists=await check(!verify&&!active);
  if(!verify){
    await idle();
    if(JSON.stringify(rows)!==JSON.stringify(easyWallets(await pull())))throw Error('SHEET_CHANGED');
    if(!exists){
      const ops=[],now=Date.now();
      for(let i=0;i<rows.length;i+=100){
        ops.push(stmt(db,`INSERT INTO pl_accounts(k,phone,enabled,unlimited,balance,spent,applied,stamp,profile)
          SELECT json_extract(value,'$[0]'),json_extract(value,'$[1]'),json_extract(value,'$[2]'),
          json_extract(value,'$[3]'),json_extract(value,'$[4]'),json_extract(value,'$[5]'),
          json_extract(value,'$[5]'),?,json_extract(value,'$[6]') FROM json_each(?)`,now,JSON.stringify(rows.slice(i,i+100))));
      }
      if(rows.length>750)throw Error('LARGE_IMPORT_REVIEW');
      await db.batch(ops);
    }
    if(!active)await migratePushDevices(env);
    await check(false);
  }
  return {status:'ok',version:'10.28.3',active,verified:rows.length,inserted:exists?0:rows.length};
}

// Owner-controlled cutover. Keep the raw bindings immutable and scope the mode to this invocation.
const commercialKey='commercial_v1', requiredKey='pl_d1_required_v1';
const commercialActions=['superadminsetupstatus','superadminsetuppause','superadminsetupinstall','superadminsetupverify','superadminsetupresume'];
async function commercialEnv(source){
  const db=source.DB;
  let raw=null;
  if(db){
    try{raw=(await stmt(db,'SELECT v FROM pl_config WHERE k=?',commercialKey).first())?.v||null;}
    catch(e){if(!/no such table: (main\.)?pl_config\b/i.test(String(e)))throw e;}
  }
  const state=raw?JSON.parse(raw):{active:scaleOn(source),paused:false};
  if(typeof state.paused!=='boolean'||typeof state.active!=='boolean')throw Error('CHECK_CONTROL_STATE');
  if(!raw&&!state.active&&source.PL_KV&&await source.PL_KV.get(requiredKey))throw Error('RESTORE_DB_BINDING');
  if(state.active&&!db)throw Error('RESTORE_DB_BINDING');
  const env=Object.create(source);
  Object.defineProperties(env,{PL_SCALE_ENABLED:{value:state.active?'1':'0'},commercial:{value:{raw,state},writable:true}});
  if(env.meter)env.meter.active=state.active;
  return env;
}
async function commercialWrite(env,next){
  const {raw}=env.commercial,db=env.DB,value=JSON.stringify(next);
  const r=await (raw===null?stmt(db,'INSERT OR IGNORE INTO pl_config(k,v) VALUES(?,?)',commercialKey,value):
    stmt(db,'UPDATE pl_config SET v=? WHERE k=? AND v=?',value,commercialKey,raw)).run();
  if(r.meta.changes!==1)throw Error('STATE_CHANGED_REFRESH');
  env.commercial={raw:value,state:next};
}
async function minuteTick(db){
  try{return Number((await db.prepare("SELECT v FROM pl_config WHERE k='cron_seen'").first())?.v||0);}
  catch(e){if(/no such table: (main\.)?pl_config\b/i.test(String(e)))return 0;throw e;}
}
async function ensureCommercialSchema(db){
  const version='10.28.22';
  const current=await db.prepare("SELECT v FROM pl_config WHERE k='commercial_schema'").first();
  if(current?.v===version)return;
  const old=await db.prepare("SELECT sql FROM sqlite_master WHERE type='index' AND name='pl_open'").first();
  const retire=old&&/^createindex(ifnotexists)?pl_openonpl_events\(k,settled,until_ms\)$/i.test(old.sql.replace(/\s/g,''))?[db.prepare('DROP INDEX IF EXISTS pl_open')]:[];
  await db.batch([...setupDDL.map(sql=>db.prepare(sql)),...retire,stmt(db,"INSERT OR REPLACE INTO pl_config VALUES('commercial_schema',?)",version)]);
}
async function commercialAdmin(env,action,p,gasUrl,edgeSecret){
  const db=env.DB,{state}=env.commercial;
  const fail=issue=>jsonResponse({status:'error',message:issue},409);
  const pull=()=>callAppsScriptBackend(gasUrl,{action:'plEasyPull',edgeSecret},35000);
  const now=Date.now();
  try{
    const tick=db?await minuteTick(db):0;
    const ready=tick>0&&now-tick<240000;
    if(action==='superadminsetupstatus'){
      if(env.meter)env.meter.show=true;
      const sample=scaleOn(env)?await scalePolicy(env):null;
      return jsonResponse({status:'ok',bound:!!db,active:state.active,paused:state.paused,cron:ready,
        lastCron:tick,verifiedAt:state.verifiedAt||0,accounts:state.accounts??null,locked:state.until>now,
        measured:sample?{reads:sample.totals.observed_reads||0,writes:sample.totals.observed_writes||0,calls:sample.totals.observed_calls||0,plan:sample.plan}:null,estimate:sample?.estimated??null,budget:sample?.budget??null,schemaVersion:'10.28.3',version:'10.28.22'});
    }
    if(!db)return fail('CONNECT_DB');
    if(!env.PL_KV||!edgeSecret||edgeSecret.length<8)return fail('CHECK_EXISTING_BINDINGS');
    if(action==='superadminsetupverify'){
      const check=await easyInstall(env,pull,true);
      return jsonResponse({...check,cron:ready,paused:state.paused});
    }
    if(p.confirm!==true)return fail('CONFIRM_REQUIRED');
    if(state.until>now)return fail('SETUP_RUNNING');
    if(action==='superadminsetuppause'){
      if(!state.paused){
        if(!env.commercial.raw){
          const tables=(await db.prepare("SELECT name FROM sqlite_master WHERE type='table'").all()).results.map(x=>x.name);
          if(!tables.includes('pl_accounts')&&tables.some(k=>!/^(_cf_|sqlite_)/.test(k)&&!['pl_config','users','credit_ledger','partner_slots','pending_manual_fulfillment'].includes(k)))return fail('CHECK_DB_IDENTITY');
          await db.prepare('CREATE TABLE IF NOT EXISTS pl_config(k TEXT PRIMARY KEY,v TEXT NOT NULL)').run();
        }
        await commercialWrite(env,{...state,paused:true,pausedAt:now,verifiedAt:0});
      }
      return jsonResponse({status:'ok',paused:true,active:state.active});
    }
    if(!state.paused)return fail('PAUSE_FIRST');
    if(action==='superadminsetupresume'&&!state.active){
      if(state.started){
        const present=await db.prepare("SELECT name FROM sqlite_master WHERE name='pl_accounts'").first();
        if(present&&await db.prepare('SELECT 1 FROM pl_accounts LIMIT 1').first())return fail('IMPORT_STARTED_RETRY_SETUP');
      }
      const removed=await stmt(db,'DELETE FROM pl_config WHERE k=? AND v=?',commercialKey,env.commercial.raw).run();
      if(removed.meta.changes!==1)return fail('STATE_CHANGED_REFRESH');
      return jsonResponse({status:'ok',paused:false,active:false});
    }
    if(!ready)return fail('WAIT_FOR_MINUTE_CRON');
    if(now-state.pausedAt<60000)return fail('WAIT_ONE_MINUTE');
    const resume=action==='superadminsetupresume';
    const leased={...state,started:true,until:now+180000,nonce:crypto.randomUUID()};
    await commercialWrite(env,leased);
    try{
      const result=await easyInstall(env,pull,resume);
      if(!resume){
        const check=await easyInstall(env,pull,true);
        if(check.verified!==result.verified)throw Error('SHEET_CHANGED');
      }
      if(Date.now()>=leased.until)throw Error('SETUP_TIMED_OUT');
      if(!state.active||!await env.PL_KV.get(requiredKey))await env.PL_KV.put(requiredKey,'1');
      await commercialWrite(env,{active:true,paused:!resume,pausedAt:state.pausedAt,verifiedAt:Date.now(),accounts:result.verified});
      return jsonResponse({...result,active:true,paused:!resume});
    }catch(e){
      await commercialWrite(env,{...state,started:!!state.started||!resume}).catch(()=>{});
      throw e;
    }
  }catch(e){const code=String(e.message||'');return fail(/^[A-Z_0-9]{3,64}$/.test(code)?code:'SETUP_CHECK_FAILED');}
}

// D1 operation metadata observed by this Worker. Buffer per isolate, so totals are lower bounds.
const observations=new Map();
function watchD1(env){
  if(!env.DB)return env;
  const db=env.DB,raw=new WeakMap(),local={reads:0,writes:0};
  const observe=r=>{local.reads+=Number(r?.meta?.rows_read||0);local.writes+=Number(r?.meta?.rows_written||0);return r;};
  function wrap(s){
    const q={bind:(...x)=>wrap(s.bind(...x)),run:async()=>observe(await s.run()),all:async()=>observe(await s.all()),
      first:async column=>{const row=(await q.all()).results[0];return row==null?null:column===undefined?row:row[column];}};
    raw.set(q,s);return q;
  }
  const api={prepare:sql=>wrap(db.prepare(sql)),batch:async list=>(await db.batch(list.map(q=>raw.get(q)||q))).map(observe)};
  const scoped=Object.create(env);
  Object.defineProperties(scoped,{DB:{value:api},meter:{value:local}});
  return scoped;
}
function saveObservations(env,ctx,scheduled=false){
  if(!env.meter||!env.DB)return;
  const day=nightly(),m=env.meter;
  const a=observations.get(day)||{reads:0,writes:0,calls:0,at:Date.now()};
  a.reads+=m.reads;a.writes+=m.writes;a.calls+=scheduled?0:1;
  observations.set(day,a);
  for(const [date,total] of observations){
    if(date===day&&total.calls<128&&Date.now()-total.at<60000&&!m.show)continue;
    observations.delete(date);
    if(date<day&&Date.now()-total.at>86400000)continue;
    const jobs=['reads','writes','calls'].map(k=>stmt(env.DB,"INSERT INTO pl_usage(day,kind,n) VALUES(?,?,?) ON CONFLICT(day,kind) DO UPDATE SET n=n+excluded.n",date,'observed_'+k,total[k]));
    ctx.waitUntil(env.DB.batch(jobs).catch(()=>{}));
  }
}

export default {
  async fetch(request, env, ctx){
    const scoped=watchD1(env);
    try{
      const res=await main281.fetch(request,scoped,ctx);
      if(res?.status===403)localOps285.denied++;
      if(res?.status===429)localOps285.limited++;
      if(['18','19'].includes(request.headers.get('X-PL-Format')) && new URL(request.url).pathname==='/exec' && /application\/json/i.test(res.headers.get('Content-Type')||'')){
        const headers=new Headers(res.headers);
        headers.delete('Content-Length');headers.delete('Content-Encoding');headers.set('Cache-Control','no-store');
        return Response.json(await public18(await res.json(),scoped),{status:res.status,headers});
      }
      return res;
    }
    finally{if(scoped.meter?.active)saveObservations(scoped,ctx);}
  },
  async scheduled(event,env,ctx){
    const scoped=watchD1(env);
    if(event.cron==='* * * * *')ctx.waitUntil(notifyRelease13(scoped).catch(()=>console.warn('Release push deferred')));
    try{return await main281.scheduled(event,scoped,ctx);}
    finally{if(scoped.meter?.active)saveObservations(scoped,ctx,true);}
  }
};
// Customer release hints contain no credentials or install URL. Always recheck Live on device.
async function releaseStatus14(env,code){
  try{
    const db=env.DB||env.PL_D1;
    const get=async k=>JSON.parse((await db.prepare("SELECT v FROM pl_config WHERE k=?").bind(k).first())?.v||'null');
    if(await get('release_sent13:'+code))return 'FCM accepted';
    const task=await get('release_pending13');
    if(task?.code===code){
      if(task.until<Date.now())return 'Expired';
      return task.error?'Failed, retry pending ('+task.error+')':task.next?'Sending':'Queued';
    }
    return (await get('release_expired14:'+code))?'Expired':'No alert recorded';
  }catch(_){return 'Status unavailable';}
}
async function queueRelease13(env,beta){
  const db=env.DB||env.PL_D1;
  if(!db)return false;
  const pending=JSON.stringify({beta:beta.buildId,code:beta.versionCode,hash:beta.apkSha256,until:Date.now()+7200000});
  await db.prepare("INSERT OR REPLACE INTO pl_config(k,v) VALUES('release_pending13',?)").bind(pending).run();
  return true;
}
async function notifyRelease13(env){
  const db=env.DB||env.PL_D1;
  if(!db)return;
  const row=await db.prepare("SELECT v FROM pl_config WHERE k='release_pending13'").first();
  if(!row?.v)return;
  const task=JSON.parse(row.v),now=Date.now();
  const clear=()=>db.prepare("DELETE FROM pl_config WHERE k='release_pending13' AND v=?").bind(row.v).run();
  if(task.until<now){
    await db.prepare("INSERT OR REPLACE INTO pl_config(k,v) VALUES(?,?)").bind('release_expired14:'+task.code,JSON.stringify({at:now})).run();
    return clear();
  }
  if(task.next>now)return;
  const res=await asset283(env,'ota-version.json',0);
  if(!res.ok)return;
  const live=await res.json();
  if(live.channel!=='live'||!task.beta||live.approvedBeta!==task.beta||live.versionCode!==task.code||
     !Number.isSafeInteger(task.code)||task.code<1||live.apkSha256!==task.hash||
     !/^[a-f0-9]{64}$/.test(task.hash)||!/^\d+\.\d+\.\d+$/.test(live.version))return;
  const key='release_sent13:'+task.code;
  if(await db.prepare("SELECT v FROM pl_config WHERE k=?").bind(key).first())return clear();
  const lease=JSON.stringify({...task,error:null,next:now+90000});
  const claim=await db.prepare("UPDATE pl_config SET v=? WHERE k='release_pending13' AND v=?").bind(lease,row.v).run();
  if(claim.meta?.changes!==1)return;
  let reason='Firebase credentials';
  try{
  const auth=await getFcmAccessTokenEdge(env);
  if(!auth?.accessToken)throw Error();
  reason='Network';
  const ack=await fetch('https://fcm.googleapis.com/v1/projects/'+encodeURIComponent(auth.projectId)+'/messages:send',{
    method:'POST',headers:{Authorization:'Bearer '+auth.accessToken,'Content-Type':'application/json'},
    body:JSON.stringify({message:{topic:'pl_customer_release',android:{priority:'HIGH',ttl:'86400s',collapse_key:'pl_release'},
      data:{type:'PL_RELEASE',code:String(task.code),version:live.version}}})
  });
  reason='FCM '+ack.status;
  if(!ack.ok||!(await ack.json()).name)throw Error();
  }catch(_){
    const failed=JSON.stringify({...task,next:Date.now()+90000,error:reason});
    await db.prepare("UPDATE pl_config SET v=? WHERE k='release_pending13' AND v=?").bind(failed,lease).run();
    return;
  }

  await db.prepare('INSERT OR REPLACE INTO pl_config(k,v) VALUES(?,?)').bind(key,JSON.stringify({at:now})).run();
  await db.prepare("DELETE FROM pl_config WHERE k='release_pending13' AND v=?").bind(lease).run();
}
async function asset283(env,path,seconds){
 const repo=String(env.OTA_GITHUB_REPO||'sh491333-arch/pocketleads-ota');
 const branch=String(env.OTA_GITHUB_BRANCH||'main');
 if(!/^[\w.-]+\/[\w.-]+$/.test(repo)||!(/^(?:ota-version(?:-beta)?\.json|PocketLeads-(?:beta|latest)\.zip|india-pincodes\.json|postcodes\/v1\/[A-Z]{2}\.bin)$/).test(path))throw Error('Asset not available');
 const token=env.OTA_GITHUB_TOKEN;
 const url=token?'https://api.github.com/repos/'+repo+'/contents/'+path+'?ref='+encodeURIComponent(branch):'https://raw.githubusercontent.com/'+repo+'/'+encodeURIComponent(branch)+'/'+path;
 const opts=token?{headers:{Authorization:'Bearer '+token,'User-Agent':'PocketLeads-Edge',Accept:'application/vnd.github.raw+json'},redirect:'manual'}:{cf:{cacheTtl:seconds,cacheEverything:true}};
 const r=await fetch(url,opts);return r.status>=300&&r.status<400?new Response(null,{status:502}):r;
}
function liveMeta283(meta){
 if(meta?.channel==='beta')delete meta.apkDownloadUrl;
 if(meta?.channel==='live' && Number.isSafeInteger(meta.versionCode) && Number.isSafeInteger(meta.minNativeCode) && meta.minNativeCode>0 && meta.minNativeCode<meta.versionCode && meta.approvedBeta && meta.sha256===meta.customerSha256 && /^[0-9a-f]{64}$/.test(meta.sha256||'')){
   meta.apkVersionCode=meta.versionCode;meta.versionCode=meta.minNativeCode;
 }
 if(meta?.channel==='live'){meta.url=meta.zipUrl=meta.proxyZipUrl;delete meta.zipFile;}
 return meta;
}
// Only the contact and the checkout state are public. Checkout stays on a fixed origin.
function commerce16(env){
  const digits=String(env.SUPPORT_WHATSAPP||'918017474811').replace(/[+ ()-]/g,'');
  const supportPhone=/^(91)?[6-9]\d{9}$/.test(digits)?'91'+digits.slice(-10):'918017474811';
  const page='';
  return {supportPhone,page,whatsapp:'https://wa.me/'+supportPhone+'?text='+encodeURIComponent('Hi PocketLeads PRO, I need help with the ₹1,999 plan.')};
}
async function sendTransactional16(req,env){
  const denied=()=>jsonResponse({status:'denied'},403);
  const secret=getConfiguredEdgeSecret(env);
  if(req.method!=='POST'||secret.length<8||!timingSafeEqualEdge(req.headers.get('X-PL-Mail-Auth'),secret))return denied();
  const key=String(env.RESEND_API_KEY||'').trim();
  if(!key)return jsonResponse({status:'unavailable',reason:'resend_key_missing'},503);
  if(!/^[!-~]+$/.test(key)||/["']/.test(key)||/^Bearer/i.test(key))
    return jsonResponse({status:'error',reason:'resend_key_format'},503);
  const invalid=()=>jsonResponse({status:'invalid'},400);
  if(Number(req.headers.get('content-length'))>100000)return invalid();
  let p;
  try{p=await req.json();}catch(_){return invalid();}
  const inbox='support@pocketleadspro.com';
  if(!p||!['welcome','ticket','reply','alert','slots','sold'].includes(p.kind))return invalid();
  const to=['ticket','alert'].includes(p.kind)?inbox:String(p.to||'').trim().toLowerCase();
  if(to.length>254||!/^[-a-z0-9._+%]+@[a-z0-9.-]+\.[a-z]{2,}$/i.test(to)||
    typeof p.subject!=='string'||!p.subject.trim()||p.subject.length>240||/[\r\n]/.test(p.subject)||
    typeof p.text!=='string'||!p.text.trim()||p.text.length>16000||
    typeof p.event!=='string'||!/^[-a-z0-9_=]{20,96}$/i.test(p.event))return invalid();
  const body={from:'PocketLeads PRO <'+inbox+'>',reply_to:inbox,to:[to],subject:p.subject,text:p.text};
  if(['welcome','slots','sold'].includes(p.kind)&&typeof p.html==='string'&&p.html.length>0&&p.html.length<=60000)body.html=p.html;
  const opts={method:'POST',redirect:'manual',
    headers:{'Content-Type':'application/json','User-Agent':'PocketLeads-Mail/1.0',Authorization:'Bearer '+key,'Idempotency-Key':'pl-'+p.kind+'-'+p.event},
    body:JSON.stringify(body)};
  for(let n=0;n<2;n++){
    const ctrl=new AbortController(),timer=setTimeout(()=>ctrl.abort(),5000);
    let delay=500;
    try{
      const out=await fetch('https://api.resend.com/emails',{...opts,signal:ctrl.signal});
      // Never forward credentials on a redirect, including on older Workers runtimes.
      if(out.status>=300&&out.status<400)return jsonResponse({status:'error',reason:'resend_redirect_blocked'},502);
      const data=await out.json().catch(()=>({}));
      if(out.ok&&typeof data?.id==='string'&&data.id)return jsonResponse({status:'ok',accepted:true,id:data.id});
      if(out.ok)return jsonResponse({status:'error',reason:'resend_missing_id'},502);
      const reason=({400:'resend_invalid_request',401:'resend_key_invalid',403:'resend_sender_or_permission',409:'resend_idempotency_conflict',422:'resend_validation',429:'resend_rate_limited'})[out.status]||'resend_http_'+out.status;
      const retry=out.headers.get('retry-after');
      if(out.status===429)delay=retry===null?1100:Number(retry)*1000;
      if(n||!(out.status===429||out.status>=500)||!Number.isFinite(delay)||delay>2000||delay<0)
        return jsonResponse({status:'error',reason},out.status===429?429:502);
    }catch(err){
      const reason=ctrl.signal.aborted?'resend_timeout':err?.name==='TypeError'?'resend_fetch_error':'resend_transport_error';
      console.warn('mail_dispatch',reason,n+1);
      if(n)return jsonResponse({status:'error',reason},502);
    }
    finally{clearTimeout(timer);}
    await new Promise(done=>setTimeout(done,delay));
  }
}

const main281={
  async fetch(request, env, ctx) {
    if (request.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: CORS_HEADERS });
    }

    const gasUrl = (env && env.GAS_BACKEND_URL) || DEFAULT_GAS_BACKEND_URL;
    const edgeSecret = getConfiguredEdgeSecret(env);
    const gas283=(url,data,timeout)=>callAppsScriptBackend(url,{...data,edgeSecret},timeout);

    try {
      const reqUrl=new URL(request.url);
      if(reqUrl.pathname==='/internal/mail')return sendTransactional16(request,env);
      if(['/app-config','/checkout','/support/whatsapp'].includes(reqUrl.pathname)){
        if(!['GET','HEAD'].includes(request.method))return jsonResponse({status:'invalid'},405);
        const {supportPhone,page,whatsapp}=commerce16(env);
        if(reqUrl.pathname==='/app-config')return jsonResponse({supportPhone,priceInr:1999,checkoutReady:ready22(env),website:'https://pocketleadspro.com'});
        return new Response(null,{status:302,headers:{Location:reqUrl.pathname==='/checkout'&&page?page:whatsapp,'Cache-Control':'no-store','Referrer-Policy':'no-referrer'}});
      }
      try{env=await commercialEnv(env);}
      catch(_){return jsonResponse({status:'error',message:'D1 connection unavailable. Check DB binding, quota and Worker logs. Extraction stopped.'},503);}
      if(reqUrl.pathname==='/ping')return Response.json({status:'ok'},{headers:CORS_HEADERS});
      if(reqUrl.pathname==='/trial'){
        if(!/^[\w-]+$/.test(env.TURNSTILE_SITE_KEY||''))return new Response('Trial setup pending',{status:503});
        return new Response("<!doctype html><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\"><title>PocketLeads PRO</title><style>body{background:#10182a;color:white;font:16px system-ui;max-width:400px;margin:8vh auto;padding:20px}b{color:#ff933c}input,button{box-sizing:border-box;width:100%;padding:14px;margin:7px 0;border:0;border-radius:10px;font:inherit}button{background:#ff8936;font-weight:bold}</style><b>PocketLeads PRO</b><h1>Claim 1,000 Free Leads</h1><p>7 days \u2022 New accounts only</p><form><input name=\"name\" placeholder=\"Full name\" required minlength=\"2\"><input name=\"email\" placeholder=\"Email for your APK\" type=\"email\" required><input name=\"phone\" placeholder=\"India \u2022 10-digit mobile\" pattern=\"[6-9][0-9]{9}\" inputmode=\"tel\" required><div class=\"cf-turnstile\" data-sitekey=\"SITE_KEY\" data-action=\"trial\"></div><input hidden name=\"otp\" placeholder=\"6-digit OTP\" inputmode=\"numeric\"><button>Send OTP</button></form><p role=\"status\"></p><script src=\"https://challenges.cloudflare.com/turnstile/v0/api.js\" async defer></script><script>\nconst f=document.querySelector('form'),b=f.querySelector('button'),m=document.querySelector('[role=status]');let otpToken='';\nf.onsubmit=async e=>{e.preventDefault(); b.disabled=true;try{const data=Object.fromEntries(new FormData(f));data.action=otpToken?'websiteverifytrial':'websitesignupotp';data.otpToken=otpToken;\nconst r=await (await fetch('/exec',{method:'POST',body:JSON.stringify(data)})).json();m.textContent=r.message||r.status;\nif(r.otpToken){otpToken=r.otpToken;for(const i of f.querySelectorAll('input:not([hidden])'))i.readOnly=true;f.elements.otp.hidden=false;f.elements.otp.required=true;b.textContent='Verify & claim';}else if(r.status==='ok'){f.hidden=true;}else if(!otpToken)window.turnstile?.reset();\n}catch{m.textContent='Please check your connection.'}finally{b.disabled=false}};\n</script>\n".replace('SITE_KEY',env.TURNSTILE_SITE_KEY),{headers:{'content-type':'text/html;charset=utf-8','cache-control':'no-store','X-Frame-Options':'DENY'}});
      }
      if(reqUrl.pathname==='/_pl_install'&&env.commercial.state.paused)return jsonResponse({status:'error',issue:'OWNER_MAINTENANCE'},409);
      if(reqUrl.pathname==='/_pl_install')return await easyRequest(request,env,gasUrl,edgeSecret);
      if (request.method === "GET" && (reqUrl.pathname.toLowerCase().endsWith("/health") || reqUrl.pathname.toLowerCase().endsWith("/health-ui"))) {
        const rlH = await enforceEdgeRateLimitV1(request, env, "superadminhealth");
        if (rlH && rlH.blocked) {
          return jsonResponse({ status: "rate_limited", message: "Too many attempts. Wait " + rlH.retryAfterSec + "s." }, 429);
        }
        const suppliedSec = String(request.headers.get("X-Edge-Secret") || "").trim();
        if (!edgeSecret || !timingSafeEqualEdge(suppliedSec, edgeSecret)) {
          await recordAdminAuthFailureEdge(request, env);
          return jsonResponse({ status: "unauthorized", message: "Valid secret required for /health" }, 401);
        }
        const report = await buildFullSystemHealthReport(env, gasUrl, edgeSecret);
        const wantJson = reqUrl.searchParams.get("format") === "json"
          || String(request.headers.get("Accept") || "").toLowerCase().includes("application/json");
        if (wantJson && !reqUrl.pathname.toLowerCase().endsWith("/health-ui")) {
          return jsonResponse(report, 200);
        }
        return new Response(renderHealthDashboardHtml(report), {
          status: 200,
          headers: {
            "Content-Type": "text/html; charset=utf-8",
            "Cache-Control": "no-store, no-cache, must-revalidate"
          }
        });
      }
      if (request.method === "POST" && reqUrl.pathname.toLowerCase().endsWith("/health-ui/promote-beta")) {
        const rlEm = await enforceEdgeRateLimitV1(request, env, "superadminpromotebetatolive");
        if (rlEm && rlEm.blocked) {
          return jsonResponse({ ok: false, status: "rate_limited", message: "Too many requests. Wait " + rlEm.retryAfterSec + "s." }, 429);
        }
        const suppliedSec = String(request.headers.get("X-Edge-Secret") || "").trim();
        if (!edgeSecret || !timingSafeEqualEdge(suppliedSec, edgeSecret)) {
          await recordAdminAuthFailureEdge(request, env);
          return jsonResponse({ ok: false, status: "unauthorized", message: "Valid CF_EDGE_SECRET required." }, 401);
        }
        const promRes = await promoteBetaToLiveEdge(env, "emergency_browser_health_ui", request.headers.get("X-Approved-Build"));
        if (promRes && promRes.ok) {
          await recordAdminAuditEdge(env, "health_ui_secret", "Emergency Health UI", "Push Beta to Live", "Requested v" + (promRes.promotedVersion || "latest"));
        }
        return jsonResponse(promRes, promRes.statusCode || (promRes.ok ? 200 : 400));
      }
      if (request.method === "GET" && reqUrl.pathname.toLowerCase().endsWith("/test-placeid")) {
        const rlT = await enforceEdgeRateLimitV1(request, env, "superadmintestplace");
        if (rlT && rlT.blocked) {
          return jsonResponse({ status: "rate_limited", message: "Too many attempts. Wait " + rlT.retryAfterSec + "s." }, 429);
        }
        const suppliedSec = String(request.headers.get("X-Edge-Secret") || "").trim();
        if (!edgeSecret || !timingSafeEqualEdge(suppliedSec, edgeSecret)) {
          await recordAdminAuthFailureEdge(request, env);
          return jsonResponse({ status: "unauthorized", message: "Valid secret required for /test-placeid" }, 401);
        }
        const rawId = String(reqUrl.searchParams.get("id") || reqUrl.searchParams.get("placeId") || "ChIJ19_fgD-n-DkRhurjjv5dEiE").trim();
        const nocache = reqUrl.searchParams.get("nocache") === "1" || reqUrl.searchParams.get("nocache") === "true";
        const cfColo = String((request.cf && request.cf.colo) || "");
        const result = await edgeFetchSinglePlaceId(rawId, env, ctx, { nocache });
        const wantJson = reqUrl.searchParams.get("format") === "json"
          || String(request.headers.get("Accept") || "").toLowerCase().includes("application/json");
        if (wantJson) {
          return jsonResponse(Object.assign({ cfColo }, result), 200);
        }
        return new Response(renderPlaceIdTestHtml(rawId, result, cfColo, nocache), {
          status: 200,
          headers: {
            "Content-Type": "text/html; charset=utf-8",
            "Cache-Control": "no-store, no-cache, must-revalidate"
          }
        });
      }
      if (request.method === "POST" && reqUrl.pathname.toLowerCase().endsWith("/razorpay-webhook")) {
        return handleRazorpayWebhookEdge(request, env, ctx, gasUrl, edgeSecret);
      }
      if (request.method === "GET" && reqUrl.pathname.toLowerCase().endsWith("/download/apk")) {
        return handleDirectAppDownloadEdge(request, env, reqUrl);
      }
      const params = await parseIncomingRequest(request);
      if(['18','19'].includes(request.headers.get('X-PL-Format'))){
        for(const k of ['provider','apiProvider','operation','op'])if(typeof params[k]==='string')
          params[k]=params[k].replace(/q18[abc]/gi,m=>({q18a:'scrappa',q18b:'serper',q18c:'numberchecker'})[m.toLowerCase()]);
        delete params.keyRow;delete params.apiKeyRow;delete params.searchKeyRow;
        delete params.excludeRows;delete params.excludeRow;delete params.failedApiId;delete params.failedKeyRow;
      }
      const action = normalizeAction(params.action || params.type || params.mode || "");
      const v19=request.headers.get('X-PL-Format')==='19'||request.headers.get('X-PL-Ledger')==='19';
      if(action!=='superadminsystemhealth')delete params.ownerOps;
      const normKey = normalizeLicenceKey(params.key || params.licenceKey || params.licenseKey || request.headers.get("X-PL-Phone") || "");
      // v10.26.01: Enforce server-side Edge Rate Limit & Anti-Brute-Force guard
      const rlCheck = await enforceEdgeRateLimitV1(request, env, action);
      if (rlCheck && rlCheck.blocked) {
        return jsonResponse({
          status: "rate_limited",
          reason: rlCheck.reason,
          retryAfterSec: rlCheck.retryAfterSec,
          message: "Too many requests from your network. Please wait " + rlCheck.retryAfterSec + " seconds."
        }, 429);
      }
      const deviceId = String(params.deviceId || params.installationId || params.ip || request.headers.get("X-PL-Device") || "").trim();

      const reqPath = new URL(request.url).pathname.toLowerCase();
      if(scaleOn(env)&&!env.DB) return jsonResponse({status:'error',message:'Missing DB binding'},503);
      const isScale=scaleOn(env),sessToken=String(request.headers.get('X-Session-Token')||params.sessionToken||'');
      if(!v19 && (sessToken.startsWith('st_18.b19-')||env.PL_REQUIRE_BATCH_19==='1') &&
        ['scalepermit','providerproxy','scalereserve','reportleadmetrics','beginextraction','getapiconfig'].includes(action)){
        return jsonResponse({status:'denied',message:'Please update PocketLeads.'},403);
      }
      if(v19 && action==='providerproxy'){
        const op=params.operation,id=String(params.permit||'').split('.')[0];
        if(!engine19(op)||!/^probe:[0-9a-f-]{36}$/.test(id)||
          !timingSafeEqualEdge(await route19(env,normKey,deviceId,id,op),String(params.permit)))return jsonResponse({status:'denied'},403);
        params.provider=engine19(op);
        params.permit=id;
      }
      if(v19 && action==='reportleadmetrics' && params.deductUniqueCredit!==false &&
        Number(params.creditToDeduct??params.rawUniqueAdded??params.uniqueAdded)>0)
        return jsonResponse({status:'denied',reason:'batch_required'},403);
      if(action==='sessioncheck286'){
        const phone=normalizeIndianPhone10Edge(normKey);
        if(request.method!=='POST'||!phone||!deviceId||!sessToken||!boundSession(await getDeviceLockRecordEdge(env,phone),deviceId,sessToken))
          return jsonResponse({status:'unauthorized',reason:'session_invalid'},401);
        const auth=await verifyStrictSessionEdge(env,phone,deviceId,sessToken);
        if(!auth.ok)return jsonResponse({status:'denied',reason:'account_restricted'},403);
        if(isScale){
          const acct=await wallet(env,normKey);
          if(!acct)return jsonResponse({status:'unavailable'},503);
          if(!active18(acct,env))return jsonResponse({status:'denied',reason:'account_restricted'},403);
        }
        if(params.checkAccess===true){
          const owner=getSuperAdminPhoneEdge(env);
          const access287=!owner?'setup':(owner===phone||await getCoAdminRecordEdge(env,phone))?'eligible':'unassigned';
          return jsonResponse({status:'ok',verified286:true,access287});
        }
        return jsonResponse({status:'ok',verified286:true});
      }
      // OTP-confirmed expired account. No login, session, extraction or partner permission is issued.
      if(action==='reneworder22'||action==='renewstatus22'){
        const t=params.expiry;
        if(!edgeSecret||!scaleOn(env)||env.commercial.state.paused||request.method!=='POST'||!deviceId||
           !Number.isSafeInteger(t)||t<Date.now()||t>Date.now()+900000||!/^([6-9][0-9]{9})$/.test(normKey)||
           !constantTimeEqualEdge(String(params.proof||''),await hmacSha256HexEdge(edgeSecret,JSON.stringify(['renew22',normKey,deviceId,t]))))
          return jsonResponse({status:'denied'},403);
        const ban=await getBannedRegistryEdge(env);
        if(ban.phones.includes(normKey)||ban.devices.includes(deviceId))return jsonResponse({status:'denied'},403);
        if(action==='reneworder22'){
          const a=await wallet(env,normKey);
          if(!a||active18(a,env))return jsonResponse({status:'denied',message:'Refresh your account before renewing.'});
        }
        return checkout22(env,normKey,{product:'annual',quantity:1,orderId:params.orderId},action==='reneworder22'?'paymentorder22':'paymentstatus22');
      }
      const protected283=['paymentorder22','paymentstatus22','getsupporttickets','submitticket','partnerdashboard','partnerbuyslots','partnerverifypayment','partnercreatecustomer','partnerrenewcustomer','accountbootstrap','getlicencestatus','check','getnotifications','activate','release','postcodes','otazip'];
      const gateway=!!edgeSecret&&constantTimeEqualEdge(String(params.edgeSecret||''),edgeSecret);
      if(!gateway){delete params.paymentVerified;delete params.verifiedActor;delete params.verifiedAdmin;}
      if(['websitecreatecustomer','partnerverifypayment'].includes(action)&&!gateway)return jsonResponse({status:'denied'},403);
      if(action==='submitticket'&&!normalizeIndianPhone10Edge(params.phone||''))return jsonResponse({status:'invalid'},400);
      if(protected283.includes(action)&&!(action==='otazip'&&params.channel==='beta')){
        const phone=normalizeIndianPhone10Edge(normKey||params.phone||params.partnerPhone||'');
        if(!phone||!deviceId||!sessToken||[params.partnerPhone,params.phone,params.userPhone].some(p=>p&&normalizeIndianPhone10Edge(p)!==phone))return jsonResponse({status:'unauthorized'},401);
        const rec=await getDeviceLockRecordEdge(env,phone);
        if(!boundSession(rec,deviceId,sessToken)||!(await verifyStrictSessionEdge(env,phone,deviceId,sessToken)).ok)return jsonResponse({status:'unauthorized'},401);
        Object.assign(params,{key:phone,phone,deviceId});
        if(action==='postcodes'){
          const cc=String(params.cc||'IN').replace(/\?v=[a-f0-9]{12}$/,'');
          if(!/^[A-Z]{2}$/.test(cc))return jsonResponse({status:'invalid'},400);
          const path=cc==='IN'?'india-pincodes.json':'postcodes/v1/'+cc+'.bin';
          const r=await asset283(env,path,86400);
          return new Response(r.ok?r.body:null,{status:r.status,headers:{...CORS_HEADERS,'Content-Type':cc==='IN'?'application/json':'application/octet-stream','Cache-Control':'private, max-age=604800'}});
        }
      }
      if(['paymirror22','paycheck22','partnerbuyslots','partnerverifypayment','partnerrenewcustomer','razorpayfulfillorder'].includes(action))
        return jsonResponse({status:'denied',message:'Use the current customer app for purchases or renewals.'},403);
      if(['paymentorder22','paymentstatus22'].includes(action)){
        if(request.method!=='POST'||!normKey||params.key!==normKey||env.commercial.state.paused)return jsonResponse({status:'denied'},403);
        return checkout22(env,normKey,params,action);
      }
      if(['verifyotp','sendotp'].includes(action)&&(!deviceId||deviceId.startsWith('web_signup')||action==='verifyotp'&&!params.otpToken))return jsonResponse({status:'invalid'},400);
      if(action==='websitesignupotp'&&!await captcha283(request,env,params))return jsonResponse({status:'denied',message:'Complete the security check.'},403);
      if(['sendotp','websitesignupotp'].includes(action)&&!await ip283(request,env,edgeSecret,'sms',12,600))return jsonResponse({status:'rate_limited'},429);


      if(env.commercial.state.paused&&(
        ['scalepermit','providerproxy','beginextraction','getapiconfig','scalereserve','edgebatchenrichwebsites','superadminbulkbonus','superadmincreateuser','superadmindeleteuser','superadminupdateuser','superadmingrantpartnerslots','superadminpromotebetatolive','partnerrenewcustomer','partnercreatecustomer','createpartnercustomer','superadminscaleupdate'].includes(action)||
        (action.startsWith('partner')&&action!=='partnerdashboard')||
        (env.commercial.state.until>Date.now()&&['cfedgepushfullmirror','superadminscalesync'].includes(action))
      ))return jsonResponse({status:'maintenance',message:'Maintenance in progress. Existing saves can sync. Retry extraction later.'},503);
      if(action==='providerproxy'&&(!isScale||!normKey||!deviceId||!['scrappa','serper','googlemaps','numberchecker'].includes(normalizeProvider(params.provider||params.apiProvider))))return jsonResponse({status:'denied'},403);
      const kind=action==='providerproxy'?'provider':action==='edgebatchenrichwebsites'?'enrich':action.startsWith('scale')?'billing':'other';
      scaleSample(env,ctx,'req:'+kind);
      if(action==='scaleconfig'){
        if(!isScale)return jsonResponse({status:'ok',active:false});
        const {plan,budget,lanes,parallel,batch,nativeOnly}=await scalePolicy(env);
        return jsonResponse({status:'ok',active:true,protocol19:true,plan,lanes,parallel,batch,nativeOnly});
      }
      if(action==='scalepermit'){
        if(!isScale)return jsonResponse({status:'unavailable'},503);
        const account=await scaleGuard(env,normKey,deviceId,sessToken);
        if(!account)return jsonResponse({status:'denied',reason:'session_check_required'},403);
        if(!account.unlimited&&account.balance<1)return jsonResponse({status:'credits_exhausted',message:'No available credits.'},403);
        if(v19&&!engine19(params.operation))return jsonResponse({status:'invalid'},400);
        return permit283(env,normKey,deviceId,account,v19?params.operation:null);
      }
      if(action==='scalereserve'||action==='scalesettle'){
        if(!isScale)return jsonResponse({status:'error',message:'Ledger unavailable'},503);
        const a=await scaleGuard(env,normKey,deviceId,sessToken,action==='scalesettle');
        if(!a)return jsonResponse({status:'denied',reason:'session_check_required',message:'Check account sync and sign in again.'},403);
        if(action==='scalereserve' && JSON.parse(a.profile).scraping===false)return jsonResponse({status:'denied'},403);
        const reserving=action==='scalereserve';
        const guarded=!!params.items19||String(params.eventId||'').startsWith('batch19:')||(v19&&reserving);
        const request19=guarded?await authorizeBatch19(env,normKey,deviceId,params,reserving)
          :{action:reserving?'reserve':'settle',eventId:params.eventId,qty:params.qty,saved:params.saved};
        if(!request19)return jsonResponse({status:'invalid',reason:'reservation_required'},400);
        const scRes = await scaleCredit(env,normKey,deviceId,request19,a);
        if(guarded&&reserving&&scRes.status==='ok')scRes.eventId=request19.eventId;
        if (action === 'scalesettle' && scRes && scRes.status === 'ok' && !scRes.duplicateEvent && Number(scRes.creditDeducted) > 0) {
          await recordCreditBurn7dKv(env, ctx, normKey, Number(scRes.creditDeducted), normKey);
        }
        return jsonResponse(scRes);
      }
      let currentWallet=null;
      if(isScale && ['providerproxy','getapiconfig','beginextraction','finishproviderattempt','reportleadmetrics'].includes(action)){
        env.sessionWaitMs=action==='providerproxy'?23000:12000;
        currentWallet=await scaleGuard(env,normKey,deviceId,sessToken);
        if(!currentWallet)return jsonResponse({status:'denied',reason:'session_check_required',message:'Account, device or session unavailable. Refresh and sign in.'},403);
        if(['providerproxy','beginextraction','getapiconfig'].includes(action)&&JSON.parse(currentWallet.profile).scraping===false)return jsonResponse({status:'denied'},403);
        if(action==='reportleadmetrics' && params.deductUniqueCredit!==false && Number(params.creditToDeduct??params.rawUniqueAdded??params.uniqueAdded)>0){
          const id='legacy:'+normKey+':'+String(params.eventId||'');
          const qty=Number(params.creditToDeduct??params.rawUniqueAdded??params.uniqueAdded);
          if(!params.eventId||!Number.isSafeInteger(Number(params.rawUniqueAdded??params.uniqueAdded))||qty>Number(params.rawUniqueAdded??params.uniqueAdded))return jsonResponse({status:'invalid'},400);
          await scaleCredit(env,normKey,deviceId,{action:'reserve',eventId:id,qty});
          const legRes = await scaleCredit(env,normKey,deviceId,{action:'settle',eventId:id,saved:qty});
          if (legRes && legRes.status === 'ok' && !legRes.duplicateEvent && Number(legRes.creditDeducted) > 0) {
            await recordCreditBurn7dKv(env, ctx, normKey, Number(legRes.creditDeducted), normKey);
          }
          return jsonResponse(legRes);
        }
      }
      if (action === "ping" || action === "status" || action === "health" || reqPath.endsWith("/health") || reqPath.endsWith("/status") || reqPath.endsWith("/ping")) {
      return Response.json({status:'ok'},{headers:CORS_HEADERS});











      }

      if(action==='pushreceipt'){
        const [id,recipient,expiry,sig,extra]=String(params.receipt||'').split('.');
        if(request.method!=='POST'||!edgeSecret||extra!==undefined||!/^[-_a-z0-9]{1,64}$/i.test(id)||!recipient||!sig||!(Number(expiry)>Date.now())||
           !['delivered','clicked'].includes(params.event)||!constantTimeEqualEdge(sig,await hmacSha256HexEdge(edgeSecret,'push:'+id+'.'+recipient+'.'+expiry)))
          return jsonResponse({status:'denied'},403);
        await recordPushEvent(env,params.receipt,params.event);
        return jsonResponse({status:'ok'});
      }
      if (action === "edgebatchenrichwebsites") {
        const enrEdgeSec = String(request.headers.get("X-Edge-Secret") || params.edgeSecret || "").trim();
        const enrAdmTok = String(request.headers.get("X-Admin-Token") || params.adminToken || "").trim();
        const enrSessTok = String(params.sessionToken || request.headers.get("X-Session-Token") || "").trim();
        let enrAuthed = !!(edgeSecret && timingSafeEqualEdge(enrEdgeSec, edgeSecret));
        if (!enrAuthed && enrAdmTok) {
          const tv = await verifySignedAdminTokenEdge(edgeSecret, enrAdmTok, getSuperAdminPhoneEdge(env), env);
          if (tv && tv.ok) enrAuthed = true;
        }
        if(!enrAuthed&&isScale){const access18=await scaleGuard(env,normKey,deviceId,enrSessTok);enrAuthed=!!access18&&JSON.parse(access18.profile).scraping!==false;}
        if (!isScale&&!enrAuthed && normKey) {
          const sc = await verifyStrictSessionEdge(env, normKey, deviceId, enrSessTok);
          if(sc?.ok && enrSessTok && deviceId && normalizeIndianPhone10Edge(normKey)){
            const lock=await getDeviceLockRecordEdge(env,normKey);
            enrAuthed=boundSession(lock,deviceId,enrSessTok);
          }
        }
        if (!enrAuthed) {
          return jsonResponse({ status: "unauthorized", message: "Active PocketLeads login required for enrichment." }, 401);
        }
        let urls = params.urls;
        if (typeof urls === "string") {
          try { urls = JSON.parse(urls); } catch (_) { urls = urls.split(",").map(x => x.trim()).filter(Boolean); }
        }
        if (!Array.isArray(urls) || !urls.length) {
          return jsonResponse({ status: "error", message: "urls array required" }, 400);
        }
        const policy=isScale?await scalePolicy(env):null;
        const qcOnly=enrAdmTok&&urls.length===1&&urls[0]==='https://example.com'&&
          (await verifySignedAdminTokenEdge(edgeSecret,enrAdmTok,getSuperAdminPhoneEdge(env),env))?.ok;
        const phase=['home','detail'].includes(params.phase)?params.phase:'';
        if(policy&&!qcOnly&&normKey&&!allowScans(normKey,policy))return jsonResponse({status:'native',reason:'busy'});
        if(policy && !qcOnly && !(await grantEnrich(env,policy,urls.length)))return jsonResponse({status:'native'});
        const batch = [...new Set(urls.slice(0,10))];
        if(batch.some(u=>typeof u!=='string'||u.length>2048))return jsonResponse({status:'invalid'},400);
        const scan=u=>edgeEnrichSingleUrl(u,env,ctx,phase,params.fresh===true).catch(()=>({inaccessible:true,edgeBlocked:true,socials:{}}));
        if(phase&&params.stream===true){
          const encoder=new TextEncoder();
          let stopped=false;
          const stream=new ReadableStream({
            start(controller){
              Promise.all(batch.map(async url=>{
                const result=await scan(url);
                if(!stopped)controller.enqueue(encoder.encode(JSON.stringify({url,result})+'\n'));
              })).then(()=>{if(!stopped)controller.close();}).catch(e=>{if(!stopped)controller.error(e);});
            },cancel(){stopped=true;}
          });
          return new Response(stream,{headers:{...CORS_HEADERS,'Content-Type':'application/x-ndjson; charset=utf-8','Cache-Control':'no-store, no-transform'}});
        }
        const settled = await Promise.all(batch.map(async (u) => [u, await scan(u)]));
        const results = {};
        for (const [u, r] of settled) results[u] = r;
        return jsonResponse({ status: "ok", count: batch.length, results }, 200);
      }

      // v10.26.09: PlaceID Turbo Edge Batch Fetcher (Scrappa Alternate — 10 Place IDs/call + 30d PL_KV Shared Cache)
      if (action === "edgebatchfetchplaceids") {
        const secPid = String(request.headers.get("X-Edge-Secret") || params.edgeSecret || "").trim();
        if (!edgeSecret || !timingSafeEqualEdge(secPid, edgeSecret)) {
          return jsonResponse({ status: "unauthorized", message: "Admin secret required for experimental PlaceID batch." }, 403);
        }
        let placeIds = params.placeIds || params.ids;
        if (typeof placeIds === "string") {
          try { placeIds = JSON.parse(placeIds); } catch (_) { placeIds = placeIds.split(",").map(x => x.trim()).filter(Boolean); }
        }
        if (!Array.isArray(placeIds) || !placeIds.length) {
          return jsonResponse({ status: "error", message: "placeIds array required" }, 400);
        }
        const nocache = params.nocache === true || params.nocache === "1" || params.nocache === "true";
        const batch = placeIds.slice(0, 10);
        const settled = await Promise.all(batch.map(async (pid) => [pid, await edgeFetchSinglePlaceId(pid, env, ctx, { nocache })]));
        const results = {};
        let okCount = 0;
        let blockedCount = 0;
        let cacheHits = 0;
        for (const [pid, r] of settled) {
          results[pid] = r;
          if (r && r.ok) okCount++;
          if (r && r.blocked) blockedCount++;
          if (r && r.fromCache) cacheHits++;
        }
        return jsonResponse({
          status: "ok",
          count: batch.length,
          okCount,
          blockedCount,
          cacheHits,
          cfColo: String((request.cf && request.cf.colo) || ""),
          results
        }, 200);
      }

      // v10.26.09: Layer 3 Phone Fallback -> Contribute freshly extracted Place IDs back into PL_KV Shared Cache
      if (action === "edgecacheplaceids") {
        const secCache = String(request.headers.get("X-Edge-Secret") || params.edgeSecret || "").trim();
        if (!edgeSecret || !timingSafeEqualEdge(secCache, edgeSecret)) {
          return jsonResponse({ status: "unauthorized", message: "Admin secret required for PlaceID KV write." }, 403);
        }
        let items = params.items;
        if (typeof items === "string") {
          try { items = JSON.parse(items); } catch (_) { items = []; }
        }
        if (!Array.isArray(items) || !items.length) {
          return jsonResponse({ status: "error", message: "items array required" }, 400);
        }
        let saved = 0;
        for (const item of items.slice(0, 20)) {
          if (!item || typeof item !== "object") continue;
          const pid = edgeNormalizePlaceIdInput(item.place_id || item.placeId || "");
          const name = String(item.company_name || "").trim();
          if (!pid || !name || name.length < 2) continue;
          const safeRow = {
            company_name: name.slice(0, 180),
            phone: edgeCleanPhone(item.phone || item.phone_number || ""),
            phone_number: edgeCleanPhone(item.phone || item.phone_number || ""),
            address: String(item.address || "").slice(0, 300),
            city: String(item.city || "").slice(0, 80),
            state: String(item.state || "").slice(0, 80),
            pincode: String(item.pincode || "").slice(0, 12),
            website: edgeCleanExternalWebsite(item.website || ""),
            category: String(item.category || "").slice(0, 100),
            categories: String(item.categories || item.category || "").slice(0, 240),
            review: String(item.review || "").slice(0, 10),
            total_reviews: String(item.total_reviews || "").slice(0, 15),
            latitude: String(item.latitude || "").slice(0, 24),
            longitude: String(item.longitude || "").slice(0, 24),
            photo_url: String(item.photo_url || "").slice(0, 400),
            photo_url_large: String(item.photo_url_large || item.photo_url || "").slice(0, 400),
            status: String(item.status || "Unknown").slice(0, 40),
            place_id: pid,
            cid: pid,
            map_link: "https://www.google.com/maps/search/?api=1&query=%20&query_place_id=" + encodeURIComponent(pid),
            source: "shared_kv_place_id"
          };
          if (edgePlaceIdRamCache.size >= 1000) {
            const fk = edgePlaceIdRamCache.keys().next().value;
            if (fk) edgePlaceIdRamCache.delete(fk);
          }
          edgePlaceIdRamCache.set(pid, safeRow);
          if (env && env.PL_KV) {
            const putP = kvPutJson(env, "pl_place_v1:" + pid, safeRow, EDGE_PLACE_TTL_SEC);
            if (ctx && typeof ctx.waitUntil === "function") ctx.waitUntil(putP);
          }
          saved++;
        }
        return jsonResponse({ status: "ok", saved }, 200);
      }

      // Real-Time Push Mirror from Google Sheets onEdit Trigger (Admin -> Cloudflare in <1s)
      if(action==='cfedgewalletdelta'){
        if(request.method!=='POST'||!edgeSecret||!timingSafeEqualEdge(String(params.edgeSecret||''),edgeSecret))return jsonResponse({status:'denied'},403);
        if(!isScale||env.commercial.state.paused||env.commercial.state.until>Date.now())return jsonResponse({status:'retry'},409);
        const keys=Object.keys(params.users||{});
        if(keys.length!==1)return jsonResponse({status:'invalid'},400);
        const k=normalizeLicenceKey(keys[0]),u=params.users[keys[0]],before=await wallet(env,k);
        if(!before||before.phone!==normalizeIndianPhone10Edge(u.phone||k))return jsonResponse({status:'retry'},409);
        await importWallets(env,params.users,Number(params.syncedAt)||Date.now());
        const after=await wallet(env,k),profile=JSON.parse(after.profile);
        if(Number(profile.rev)!==u.plRev||Number(profile.net)!==u.plNet)return jsonResponse({status:'retry'},409);
        edgeLiveCredits.set(k,after.unlimited?UNLIMITED_USAGE_LIMIT:after.balance);
        edgeSessions.clear();edgeBootstrapCache.clear();edgePartnerDashCache.clear();invalidateDashCaches(env,ctx);
        if(ctx?.waitUntil)ctx.waitUntil(dispatchSilentSyncPushEdge(env,[after.phone],'sheet_edit'));
        return jsonResponse({status:'ok',scaleActive:true,mirrorUpdated:true,walletConfirmed:true});
      }
      if (action === "cfedgepushfullmirror") {
        if (!edgeSecret || edgeSecret.length < 8) {
          return jsonResponse({ status: "error", reason: "edge_secret_not_configured", message: "CF_EDGE_SECRET is not configured in Cloudflare Worker Secrets." }, 503);
        }
        if (String(params.edgeSecret || "").trim() !== edgeSecret) {
          return jsonResponse({ status: "denied", message: "Invalid edge secret" }, 403);
        }
        if (params.notifications && Array.isArray(params.notifications)) {
          cachedNotifications = {
            data: { status: "ok", notifications: params.notifications, count: params.notifications.length },
            expiresAt: Date.now() + 300000
          };
        }
        if(isScale){
          await stmt(env.DB,"INSERT OR REPLACE INTO pl_config VALUES('api_epoch',?)",crypto.randomUUID()).run();
          await importWallets(env,params.users,Number(params.syncedAt)||Date.now());
          if(params.confirmWalletKey){
            const k=String(params.confirmWalletKey),u=params.users?.[k];
            const rec=u && await wallet(env,normalizeLicenceKey(k));
            const prof=rec && JSON.parse(rec.profile);
            if(!prof || Number(prof.rev)!==u.plRev || Number(prof.net)!==u.plNet)
              return jsonResponse({status:'retry',mirrorUpdated:false,walletConfirmed:false},409);
          }
          if(params.users && Object.keys(params.users).length===1){
            const [k,u]=Object.entries(params.users)[0];
            if(u.plRev>0){
              const rec=await wallet(env,normalizeLicenceKey(k));
              if(!rec||Number(JSON.parse(rec.profile).rev)<u.plRev)return jsonResponse({status:'retry',mirrorUpdated:false},409);
            }
          }
          await migratePushDevices(env);
        }
        const changedPhones = [];
        if (params.users && typeof params.users === "object") {
          for (const [uKey, uObj] of Object.entries(params.users)) {
            if (!uObj) continue;
            const p10 = normalizeIndianPhone10Edge(uObj.phone || uObj.phone10 || uKey);
            const nextCred = (uObj.availableCredit !== undefined && uObj.availableCredit !== "unlimited") ? Number(uObj.availableCredit || 0) : null;
            const prevCred = edgeLiveCredits.has(uKey) ? edgeLiveCredits.get(uKey) : null;
            const prevDir = p10 ? edgePhoneDirectory.get(p10) : null;
            const statusChanged = prevDir && (Boolean(prevDir.active) !== (uObj.active !== false));
            if (p10 && ((nextCred !== null && prevCred !== null && nextCred !== prevCred) || statusChanged)) {
              changedPhones.push(p10);
            }
            if (nextCred !== null) {
              edgeLiveCredits.set(uKey, nextCred);
            }
          }
          edgeSessions.clear();
          edgeBootstrapCache.clear();
          edgePartnerDashCache.clear();
          invalidateDashCaches(env, ctx);
        }
        if(env.PL_KV && Array.isArray(params.statusEdits) && params.statusEdits.length){
          const reg=JSON.parse(JSON.stringify(await getBannedRegistryEdge(env)));
          const changed=new Set(params.statusEdits);
          let dirty=false;
          for(const [key,u] of Object.entries(params.users||{})){
            const phone=normalizeIndianPhone10Edge(u.phone||key);
            if(!phone || phone===getSuperAdminPhoneEdge(env) || !changed.has(phone))continue;
            const banned=String(u.licenceStatus||'').trim().toLowerCase()==='banned';
            if(banned!==reg.phones.includes(phone)){await updateBanLinks(env,reg,phone,!banned);dirty=true;}
          }
          if(dirty){await env.PL_KV.put('banned_devices_v1',JSON.stringify(reg));edgeBannedCache={data:reg,expiresAt:Date.now()+20000};}
        }
        ingestMirrorPhonesEdge(params);
        persistPhoneDirectoryToKv(env, ctx);
        if (changedPhones.length && ctx && typeof ctx.waitUntil === "function") {
          ctx.waitUntil(dispatchSilentSyncPushEdge(env, changedPhones, "sheet_edit"));
        }
        return jsonResponse({ status: "ok", mirrorUpdated: true, walletConfirmed:!!(isScale && params.confirmWalletKey), scaleActive:isScale, phoneCount: edgePhoneDirectory.size, silentPushTargets: changedPhones.length, syncedAt: Date.now() });
      }

      // 1. Broadcast + Scoped Private Notifications (SC-01: private ticket replies NEVER cached globally!)
      if (action === "getnotifications") {
        const forceNotif = String(params.force || reqUrl.searchParams.get("force") || "") === "1";
        const reqUserPhone = normalizeIndianPhone10Edge(params.phone || normKey || "");
        if (!forceNotif && !reqUserPhone && cachedNotifications.data && Date.now() < cachedNotifications.expiresAt) {
          return jsonResponse(cachedNotifications.data);
        }
        const notifRes = await gas283(gasUrl, params, 15000);
        if (notifRes && notifRes.status === "ok") {
          const publicOnly = Array.isArray(notifRes.notifications) ? notifRes.notifications.filter(n => !n.isPrivate) : [];
          if (!reqUserPhone && !notifRes.hasPrivate) {
            cachedNotifications = {
              data: { status: "ok", notifications: publicOnly, count: publicOnly.length, hasPrivate: false },
              expiresAt: Date.now() + 60000
            };
          }
        }
        return jsonResponse(notifRes);
      }

      // 1A. SUPER-FAST Registered Phone Check + Textplate 6-Digit OTP Engine (Cloudflare Edge!)
      if (action === "checkphoneregistered") {
        const phone10 = normalizeIndianPhone10Edge(params.phone || params.mobile || params.phoneNumber || params.mobileNumber || "");
        if (!phone10) {
          return jsonResponse({ status: "invalid", reason: "invalid_phone", message: "Please enter a valid 10-digit mobile number." });
        }
        const lookup = await lookupRegisteredPhoneFastEdge(gasUrl, edgeSecret, phone10, ctx);
        if (!lookup.found || !lookup.entry) {
          return jsonResponse({
            status: "not_registered",
            registered: false,
            phone10,
            reason: "phone_not_registered",
            checkSource: lookup.source,
            elapsedMs: lookup.elapsedMs,
            message: "This phone number is not registered. Please contact admin."
          });
        }
        return jsonResponse({
          status: "ok",
          registered: true,
          phone10,
          phoneE164: "+91" + phone10,
          active: lookup.entry.active !== false,
          validityActive: lookup.entry.validityActive !== false,
          validityExpired: !!lookup.entry.validityExpired,

          checkSource: lookup.source,
          elapsedMs: lookup.elapsedMs
        });
      }


      // 1B. WEBSITE OTP-GATED SIGNUP (FREE TRIAL) & SIGN-IN (PRIVATE APK DOWNLOAD PORTAL)
      if (action === "websitesignupotp") {
        await hydratePhoneDirectoryFromKv(env);
        const name = String(params.name || params.customerName || "").trim();
        const email = String(params.email || params.customerEmail || "").trim().toLowerCase();
        const phone10 = normalizeIndianPhone10Edge(params.phone || params.mobile || "");
        if (!name || name.length < 2) return jsonResponse({ status: "invalid", message: "Please enter your full name." });
        if (!email || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) return jsonResponse({ status: "invalid", message: "Please enter a valid email address." });
        if (!phone10) return jsonResponse({ status: "invalid", message: "Please enter a valid 10-digit Indian mobile number." });

        const now = Date.now();
        const kvWebCd = (env && env.PL_KV) ? await kvGetJson(env, "otp_cd_web_" + phone10) : null;
          const cdUntil = Math.max(edgeOtpResendCooldown.get("web_" + phone10) || 0, Number((kvWebCd && kvWebCd.until) || 0));
        if (cdUntil > now) {
          const waitSec = Math.max(1, Math.ceil((cdUntil - now) / 1000));
          return jsonResponse({ status: "rate_limited", retryAfterSec: waitSec, message: `Please wait ${waitSec} seconds before requesting another OTP.` });
        }

        const lookup = await lookupRegisteredPhoneFastEdge(gasUrl, edgeSecret, phone10, ctx);
        if (lookup.found && lookup.entry) {
          return jsonResponse({
            status: "already_registered",
            message: "This mobile number is already registered. Please switch to 'Existing User — Sign In' to download your APK."
          });
        }

        let tpCreds = resolveTextplateCredentialsEdge(env);
        if (!tpCreds.apiKey || !tpCreds.templateId) {
          await ensureEdgePhoneMirror(gasUrl, edgeSecret, ctx, true);
          tpCreds = resolveTextplateCredentialsEdge(env);
        }
        if (!tpCreds.apiKey || !tpCreds.templateId) {
          return jsonResponse({ status: "error", message: "SMS OTP service not configured yet. Please contact support." });
        }

        const otpCode = generateSecure6DigitOtpEdge();
        const phoneE164 = "+91" + phone10;
        const smsRes = await sendTextplateOtpEdge(tpCreds.apiKey, tpCreds.templateId, phoneE164, otpCode);
        if (!smsRes.ok) {
          return jsonResponse({ status: "error", message: smsRes.message || "Unable to send SMS OTP right now. Please try again." });
        }

        const signed = await createSignedOtpTokenEdge(edgeSecret, phone10, phone10, otpCode, 'web_signup:'+await hmacSha256HexEdge(edgeSecret,JSON.stringify([name,email])));
        const webCdUntil = Date.now() + OTP_RESEND_COOLDOWN_MS;
          edgeOtpResendCooldown.set("web_" + phone10, webCdUntil);
          if (env && env.PL_KV && ctx && typeof ctx.waitUntil === "function") ctx.waitUntil(kvPutJson(env, "otp_cd_web_" + phone10, { until: webCdUntil }, 60));
        return jsonResponse({
          status: "ok",
          otpSent: true,
          phone10,
          otpToken: signed.token,
          expiresInSec: Math.round(OTP_TTL_MS / 1000),
          message: `6-digit verification OTP sent to +91 ${phone10}.`
        });
      }

      if (action === "websiteverifytrial") {
        const name = String(params.name || params.customerName || "").trim();
        const email = String(params.email || params.customerEmail || "").trim().toLowerCase();
        const phone10 = normalizeIndianPhone10Edge(params.phone || params.mobile || "");
        const otpCode = String(params.otp || params.otpCode || "").replace(/\D+/g, "").trim();
        const otpToken = String(params.otpToken || "").trim();
        if (!phone10 || !/^\d{6}$/.test(otpCode) || !otpToken) {
          return jsonResponse({ status: "invalid", message: "Please enter a valid 6-digit OTP." });
        }

        const vRes = await verifySignedOtpTokenEdge(edgeSecret, otpToken, phone10, otpCode,env,'web_signup:'+await hmacSha256HexEdge(edgeSecret,JSON.stringify([name,email])));
        if (!vRes.ok) {
          return jsonResponse({ status: vRes.status || "invalid", message: vRes.message || "Invalid or expired OTP." });
        }
        const kvUsedOtp = (env && env.PL_KV && vRes.nonce) ? await kvGetJson(env, "otp_used_" + vRes.nonce) : null;
        if (edgeUsedOtpNonces.has(vRes.nonce) || kvUsedOtp) {
          return jsonResponse({ status: "invalid", message: "This OTP was already used. Please request a new OTP." });
        }
        edgeUsedOtpNonces.set(vRes.nonce, vRes.expiresAt);
        if (env && env.PL_KV && vRes.nonce && ctx && typeof ctx.waitUntil === "function") {
          ctx.waitUntil(kvPutJson(env, "otp_used_" + vRes.nonce, { used: 1 }, 600));
        }

        if(!await ip283(request,env,edgeSecret,'trial',2,86400))return jsonResponse({status:'rate_limited',message:'Trial daily limit reached.'},429);
        const createRes = await gas283(gasUrl, {
          action: "websiteCreateCustomer",
          edgeSecret: edgeSecret,
          customerName: name,
          customerPhone: phone10,
          customerEmail: email,
          plan: "trial",
          credits: 1000
        }, 25000);

        if (!createRes || createRes.status !== "ok") {
          return jsonResponse({ status: (createRes && createRes.status) || "error", message: (createRes && createRes.message) || "Could not create trial account." });
        }

        if(isScale)await importWallets(env,{[phone10]:{phone:phone10,userName:name,active:true,availableCredit:1000,plan:"trial"}});
        // Cache new user in Edge phone directory so instant APK login works right away!
        edgePhoneDirectory.set(phone10, {
          key: phone10,
          phone10: phone10,
          active: true,
          validityActive: true,
          name: name,
          email: email,
          credits: 1000
        });

        const downloads = resolvePrivateDownloadUrlsEdge(env);
        return jsonResponse({
          status: "ok",
          emailSent: !!createRes.emailSent,
          user: { name, phone10, email, credits: 1000, validity: "Free Trial (7 Days)" },
          downloads,
          message: createRes.emailSent ? "Mobile verified! 1,000 Free Credits activated & welcome email sent." : "Mobile verified! 1,000 Free Credits activated. Use the direct download buttons below to install."
        });
      }

      if (action === "websiteverifylogin") {
        await hydratePhoneDirectoryFromKv(env);
        const phone10 = normalizeIndianPhone10Edge(params.phone || params.mobile || "");
        const otpCode = String(params.otp || params.otpCode || "").replace(/\D+/g, "").trim();
        const otpToken = String(params.otpToken || "").trim();
        if (!phone10 || !/^\d{6}$/.test(otpCode) || !otpToken) {
          return jsonResponse({ status: "invalid", message: "Please enter a valid 6-digit OTP." });
        }

        const vRes = await verifySignedOtpTokenEdge(edgeSecret, otpToken, phone10, otpCode,env);
        if (!vRes.ok) {
          return jsonResponse({ status: vRes.status || "invalid", message: vRes.message || "Invalid or expired OTP." });
        }
        const kvUsedOtp = (env && env.PL_KV && vRes.nonce) ? await kvGetJson(env, "otp_used_" + vRes.nonce) : null;
        if (edgeUsedOtpNonces.has(vRes.nonce) || kvUsedOtp) {
          return jsonResponse({ status: "invalid", message: "This OTP was already used. Please request a new OTP." });
        }
        edgeUsedOtpNonces.set(vRes.nonce, vRes.expiresAt);
        if (env && env.PL_KV && vRes.nonce && ctx && typeof ctx.waitUntil === "function") {
          ctx.waitUntil(kvPutJson(env, "otp_used_" + vRes.nonce, { used: 1 }, 600));
        }

        const lookup = await lookupRegisteredPhoneFastEdge(gasUrl, edgeSecret, phone10, ctx);
        if (!lookup || !lookup.found || !lookup.entry) {
          return jsonResponse({ status: "not_registered", message: "This mobile number is not registered. Please start a Free Trial or purchase a plan." });
        }
        const entry = lookup.entry;
        if (entry.active === false) {
          return jsonResponse({ status: "inactive", message: "Your PocketLeads account is inactive. Please contact support." });
        }
        if (entry.validityActive === false) {
          return jsonResponse({ status: entry.validityExpired ? "expired" : "invalid", message: "Your PocketLeads plan has expired. Please renew to download." });
        }
        const downloads = resolvePrivateDownloadUrlsEdge(env);
        return jsonResponse({
          status: "ok",
          user: {
            name: entry.name || ("User " + phone10),
            phone10,
            email: entry.email || "",
            validity: entry.expiryDate || "Active"
          },
          downloads,
          message: "OTP verified! Your private app download links are unlocked."
        });
      }

      if (action === "sendotp") {
        await hydratePhoneDirectoryFromKv(env);
        const phone10 = normalizeIndianPhone10Edge(params.phone || params.mobile || params.phoneNumber || params.mobileNumber || "");
        if (!phone10) {
          return jsonResponse({ status: "invalid", reason: "invalid_phone", message: "Please enter a valid 10-digit Indian mobile number." });
        }
        const now = Date.now();
        const kvAppCd = (env && env.PL_KV) ? await kvGetJson(env, "otp_cd_" + phone10) : null;
          const cdUntil = Math.max(edgeOtpResendCooldown.get(phone10) || 0, Number((kvAppCd && kvAppCd.until) || 0));
        if (cdUntil > now) {
          const waitSec = Math.max(1, Math.ceil((cdUntil - now) / 1000));
          return jsonResponse({
            status: "rate_limited",
            reason: "otp_cooldown",
            retryAfterSec: waitSec,
            message: `Please wait ${waitSec} seconds before requesting another OTP.`
          });
        }

        const lookup = await lookupRegisteredPhoneFastEdge(gasUrl, edgeSecret, phone10, ctx);
        if (!lookup.found || !lookup.entry) {
          return jsonResponse({
            status: "not_registered",
            registered: false,
            phone10,
            reason: "phone_not_registered",
            checkSource: lookup.source,
            checkMs: lookup.elapsedMs,
            message: "This phone number is not registered. Please contact admin."
          });
        }
        const entry = lookup.entry;
        const renewOnly22=params.renew22===true && entry.validityExpired===true && ready22(env) && scaleOn(env) && !env.commercial.state.paused && (entry.active!==false||/^expired$/i.test(entry.licenceStatus||''));
        if (!renewOnly22 && entry.active === false) {
          return jsonResponse({
            status: "inactive",
            reason: "licence_inactive",
            supportEmail: entry.supportEmail || "",
            message: "This account is inactive. Please contact admin."
          });
        }
        if (!renewOnly22 && entry.validityActive === false) {
          return jsonResponse({
            status: entry.validityExpired ? "expired" : "invalid",
            reason: "licence_expired",

            supportEmail: entry.supportEmail || "",
            message: `This licence expired${entry.expiryDate ? " on " + entry.expiryDate : ""}. Please contact admin to renew.`
          });
        }

        let tpCreds = resolveTextplateCredentialsEdge(env);
        if (!tpCreds.apiKey || !tpCreds.templateId) {
          // One-time mirror refresh in case admin just filled 'OTP SMS Config' sheet
          await ensureEdgePhoneMirror(gasUrl, edgeSecret, ctx, true);
          tpCreds = resolveTextplateCredentialsEdge(env);
        }
        if (!tpCreds.apiKey || !tpCreds.templateId) {
          return jsonResponse({
            status: "error",
            errorCode: "TEXTPLATE_NOT_CONFIGURED",
            message: "Textplate API Key or Template ID is missing. Add them in Google Sheet tab 'OTP SMS Config' (Provider = textplate)."
          });
        }

        const otpCode = generateSecure6DigitOtpEdge();
        const phoneE164 = "+91" + phone10;
        const smsRes = await sendTextplateOtpEdge(tpCreds.apiKey, tpCreds.templateId, phoneE164, otpCode);
        if (!smsRes.ok) {
          return jsonResponse({
            status: "error",
            errorCode: smsRes.errorCode || "OTP_SEND_FAILED",
            httpStatus: smsRes.httpStatus || 502,
            message: smsRes.message || "Unable to send OTP via Textplate."
          });
        }

        if (ctx && typeof ctx.waitUntil === "function") {
          ctx.waitUntil(gas283(gasUrl, {
            action: "recordOtpSent",
            edgeSecret,
            phone: phone10
          }, 12000).catch(() => null));
        }
        const signed = await createSignedOtpTokenEdge(edgeSecret, phone10, entry.key, otpCode, deviceId);
        const appCdUntil = Date.now() + OTP_RESEND_COOLDOWN_MS;
          edgeOtpResendCooldown.set(phone10, appCdUntil);
          if (env && env.PL_KV && ctx && typeof ctx.waitUntil === "function") ctx.waitUntil(kvPutJson(env, "otp_cd_" + phone10, { until: appCdUntil }, 60));
        if (edgeOtpResendCooldown.size > 3000) {
          const oldest = edgeOtpResendCooldown.keys().next().value;
          if (oldest) edgeOtpResendCooldown.delete(oldest);
        }

        return jsonResponse({
          status: "ok",
          otpSent: true,
          phone10,
          phoneE164,
          otpToken: signed.token,
          expiresInSec: Math.round(OTP_TTL_MS / 1000),
          resendAfterSec: Math.round(OTP_RESEND_COOLDOWN_MS / 1000),
          checkSource: lookup.source,
          checkMs: lookup.elapsedMs,
          smsMs: smsRes.elapsedMs,
          message: `6-digit OTP sent to ${phoneE164}. Valid for 5 minutes.`
        });
      }

      if (action === "verifyotp") {
        const phone10 = normalizeIndianPhone10Edge(params.phone || params.mobile || params.phoneNumber || params.mobileNumber || "");
        const otpCode = String(params.otp || params.otpCode || params.code || "").replace(/\D+/g, "").trim();
        const otpToken = String(params.otpToken || "").trim();
        if (!phone10) return jsonResponse({ status: "invalid", reason: "invalid_phone", message: "Please enter a valid 10-digit mobile number." });
        if (!/^\d{6}$/.test(otpCode)) return jsonResponse({ status: "invalid", reason: "invalid_otp_format", message: "Please enter the 6-digit OTP." });
        if (!deviceId) return jsonResponse({ status: "invalid", reason: "missing_device_id", message: "Device identity missing. Please retry." });

        // If client has an Edge-signed otpToken, verify instantaneously at Cloudflare Edge!
        if (otpToken) {
          const vRes = await verifySignedOtpTokenEdge(edgeSecret, otpToken, phone10, otpCode,env,deviceId);
          if (!vRes.ok) {
            return jsonResponse({
              status: vRes.status || "invalid",
              reason: vRes.reason || "invalid_otp",
              attemptsLeft: vRes.attemptsLeft,
              message: vRes.message || "Invalid or expired OTP."
            });
          }
          if (env && env.PL_KV && vRes && vRes.nonce) {
            const usedKv = edgeUsedNonces.has(vRes.nonce) ? { used: 1 } : await kvGetJson(env, "otp_used_" + vRes.nonce);
            if (usedKv) {
              return jsonResponse({ status: "invalid", reason: "otp_already_used", message: "This OTP was already used. Please request a new OTP." });
            }
          }


          let serverResolvedKey = vRes.licenceKey || "";
          if (!serverResolvedKey) {
            const postOtpLookup = await lookupRegisteredPhoneFastEdge(gasUrl, edgeSecret, phone10, ctx);
            if (postOtpLookup && postOtpLookup.found && postOtpLookup.entry && postOtpLookup.entry.key) {
              serverResolvedKey = postOtpLookup.entry.key;
            } else {
              serverResolvedKey = phone10;
            }
          }
          const resolvedKey = normalizeLicenceKey(serverResolvedKey);
          edgeSessions.delete(resolvedKey + "|" + deviceId);
          edgeBootstrapCache.delete(resolvedKey + "|" + deviceId);

          // Activate device using the EXISTING authoritative licence verification flow!
          const actRes = await gas283(gasUrl, {
            action: "activate",
            key: resolvedKey,
            deviceId,
            installationId: deviceId,
            legacyIp: String(params.legacyIp || ""),
            legacyDeviceId: String(params.legacyDeviceId || "")
          }, 25000);

          if(params.renew22===true && resolvedKey===phone10 && ready22(env) && scaleOn(env) &&
             (actRes?.status==='expired'||actRes?.status==='inactive'&&/^expired$/i.test(actRes.licenceStatus||''))){
            const expiry=Date.now()+15*60000;
            const proof=await hmacSha256HexEdge(edgeSecret,JSON.stringify(['renew22',phone10,deviceId,expiry]));
            return jsonResponse({status:'renew_only',expiry,proof,renewDevice:deviceId});
          }
          if (actRes && actRes.status === "ok") {
            actRes.key = resolvedKey;
            actRes.licenceKey = resolvedKey;
            actRes.phone = phone10;
            actRes.phoneE164 = "+91" + phone10;
            actRes.otpVerified = true;
            const saPhone = getSuperAdminPhoneEdge(env);
            const appFlavor = String(params.appFlavor || "").trim().toLowerCase();
            const isCustomerApk = appFlavor === "customer";
            const isMasterLogin = appFlavor==="admin" && (phone10 === saPhone);
            const coAdminRec = (!isCustomerApk && !isMasterLogin && appFlavor === "admin") ? (await getCoAdminRecordEdge(env, phone10)) : null;
            const isCoAdminLogin = !!coAdminRec;
            if (isMasterLogin || isCoAdminLogin) {
              actRes.isSuperAdmin = true;
              actRes.isMasterOwner = isMasterLogin;
              actRes.isCoAdmin = isCoAdminLogin;
              actRes.adminPermissions = isMasterLogin ? ALL_COADMIN_PERMS.slice() : (Array.isArray(coAdminRec.permissions) ? coAdminRec.permissions : []);
              actRes.adminToken = await createSignedAdminTokenEdge(edgeSecret, phone10, deviceId);
              // v10.24.00: Pre-warm Super Admin & Partner caches in background so opening panel is INSTANT (<100ms)!
              if (ctx && typeof ctx.waitUntil === "function") {
                const warmTok = actRes.adminToken;
                ctx.waitUntil((async () => {
                  try {
                    const freshSa = await gas283(gasUrl, {
                      action: "superAdminDashboard",
                      key: saPhone,
                      adminPhone: saPhone,
                      adminToken: warmTok,
                      deviceId: deviceId
                    }, 28000);
                    if (freshSa && freshSa.status === "ok") {
                      const t = Date.now();
                      edgeSaDashCache.data = freshSa;
                      edgeSaDashCache.fetchedAt = t;
                      edgeSaDashCache.expiresAt = t + 3600000;
                      await kvPutJson(env, "sa_dash_v1", { data: freshSa, fetchedAt: t, expiresAt: t + 3600000 }, 3600);
                    }
                  } catch (_) {}
                })());
              }
            } else {
              actRes.isSuperAdmin = false;
              delete actRes.adminToken;
            }
            if (vRes && vRes.nonce) {
              edgeUsedOtpNonces.set(vRes.nonce, vRes.expiresAt);
              if (edgeUsedOtpNonces.size > 3000) {
                const oldest = edgeUsedOtpNonces.keys().next().value;
                if (oldest) edgeUsedOtpNonces.delete(oldest);
              }
              edgeUsedNonces.add(vRes.nonce); if (edgeUsedNonces.size > 1000) edgeUsedNonces.clear();
              if (env && env.PL_KV) {
                const pNonce = kvPutJson(env, "otp_used_" + vRes.nonce, { used: 1 }, 600);
                if (ctx && typeof ctx.waitUntil === "function") ctx.waitUntil(pNonce);
              }
            }
            const rawAvail = (actRes.account && actRes.account.availableCredit !== undefined)
              ? actRes.account.availableCredit
              : (actRes.availableCredit !== undefined ? actRes.availableCredit : actRes.structuredCredit);
            if (rawAvail !== null && rawAvail !== undefined && rawAvail !== "" && Number.isFinite(Number(rawAvail))) {
              edgeLiveCredits.set(resolvedKey, Math.max(0, Number(rawAvail)));
            }
          }
          if (actRes && actRes.status === "ok" && deviceId) {
            const devReg = await registerStrictDeviceSessionEdge(
              env,
              phone10,
              deviceId,
              String(params.deviceType || (String(params.appFlavor || "") ? "mobile" : "pc")),
              String(params.deviceLabel || ""),params.appFlavor,v19
            );
            if (!devReg.ok) {
              return jsonResponse({ status: "denied", reason: devReg.reason, message: devReg.message }, 403);
            }
            actRes.sessionToken = devReg.sessionToken;
            actRes.deviceMode = (devReg.deviceLock && devReg.deviceLock.mode) || "1m_1pc";
          }
          if(isScale&&actRes?.status==="ok")setWallet(actRes,await wallet(env,resolvedKey));
          return jsonResponse(actRes);
        }

        // Fallback: if otpToken wasn't passed (e.g., OTP was sent via GAS fallback), forward to GAS verifyOtp
        const gasVerifyRes = await gas283(gasUrl, params, 25000);
        if (gasVerifyRes && gasVerifyRes.status === "ok") {
          const saPhone = getSuperAdminPhoneEdge(env);
          const appFlavor2 = String(params.appFlavor || "").trim().toLowerCase();
          const isCust2 = appFlavor2 === "customer";
          const isMaster2 = appFlavor2==="admin" && (phone10 === saPhone);
          const coRec2 = (!isCust2 && !isMaster2 && appFlavor2 === "admin") ? (await getCoAdminRecordEdge(env, phone10)) : null;
          const isCoAdmin2 = !!coRec2;
          if (isMaster2 || isCoAdmin2) {
            gasVerifyRes.isSuperAdmin = true;
            gasVerifyRes.isMasterOwner = isMaster2;
            gasVerifyRes.isCoAdmin = isCoAdmin2;
            gasVerifyRes.adminPermissions = isMaster2 ? ALL_COADMIN_PERMS.slice() : (Array.isArray(coRec2.permissions) ? coRec2.permissions : []);
            gasVerifyRes.adminToken = await createSignedAdminTokenEdge(edgeSecret, phone10, deviceId);
          } else {
            gasVerifyRes.isSuperAdmin = false;
            gasVerifyRes.isMasterOwner = false;
            delete gasVerifyRes.adminToken;
          }
        }
        if (gasVerifyRes && gasVerifyRes.status === "ok" && deviceId) {
          const devReg2 = await registerStrictDeviceSessionEdge(
            env,
            phone10,
            deviceId,
            String(params.deviceType || (String(params.appFlavor || "") ? "mobile" : "pc")),
            String(params.deviceLabel || ""),params.appFlavor,v19
          );
          if (!devReg2.ok) {
            return jsonResponse({ status: "denied", reason: devReg2.reason, message: devReg2.message }, 403);
          }
          gasVerifyRes.sessionToken = devReg2.sessionToken;
          gasVerifyRes.deviceMode = (devReg2.deviceLock && devReg2.deviceLock.mode) || "1m_1pc";
        }
        if(isScale&&gasVerifyRes?.status==="ok")setWallet(gasVerifyRes,await wallet(env,normalizeLicenceKey(gasVerifyRes.key||phone10)));
        return jsonResponse(gasVerifyRes);
      }

      // 1B. Instant Edge Route Selection, Begin Extraction & Failover (0ms in Edge RAM — zero Google Sheet / ScriptLock wait!)
      if ((action === "getapiconfig" || action === "beginextraction" || action === "finishproviderattempt") && normKey && deviceId) {
        const suppliedSess = String(params.sessionToken || request.headers.get("X-Session-Token") || "").trim();
        const sessCheck = await verifyStrictSessionEdge(env, normKey, deviceId, suppliedSess);
        if (!sessCheck.ok) {
          return jsonResponse({ status: "session_kicked", reason: sessCheck.reason, message: sessCheck.message }, 401);
        }
        const sRes = await ensureEdgeSession(gasUrl, edgeSecret, normKey, deviceId,false,env);
        if (!sRes.ok) return jsonResponse(sRes.errorResponse);
        const sess = sRes.sess;
        if(currentWallet){
          sess.unlimited=!!currentWallet.unlimited;
          edgeLiveCredits.set(normKey,currentWallet.balance);
          setWallet(sess,currentWallet);
        }
        const liveCred = sess.unlimited ? UNLIMITED_USAGE_LIMIT : Number(edgeLiveCredits.get(normKey) ?? sess.availableCredit ?? 0);
        if (!sess.unlimited && liveCred <= 0) {
          return jsonResponse({
            status: "credits_exhausted",
            errorCode: "LICENSE_CREDIT_EXHAUSTED",
            reason: "licence_credit_exhausted",
            message: "No Available Credit. Buy Credits to continue."
          });
        }
        const desiredProv = normalizeProvider(params.provider || params.apiProvider || "");
        if (action === "getapiconfig") {
          if (desiredProv === "numberchecker") {
            const excludeRowNum = parseInt(String(params.excludeRows || params.excludeRow || "").split(",")[0], 10) || 0;
            const hasExistingPool = sess && sess.pools && Array.isArray(sess.pools.numberchecker) && sess.pools.numberchecker.length > 0;
            let ncKey = selectHealthyPoolKeyEdge(sess, "numberchecker", excludeRowNum);
            if (!ncKey && !hasExistingPool) {
              const freshS = await ensureEdgeSession(gasUrl, edgeSecret, normKey, deviceId,true,env);
              if (freshS.ok && freshS.sess) {
                ncKey = selectHealthyPoolKeyEdge(freshS.sess, "numberchecker", excludeRowNum);
              }
            }
            if (ncKey) {
              const poolArr = (sess && sess.pools && sess.pools.numberchecker) || edgeWaPoolCache.pool || [ncKey];
              const routeOut = buildPublicRouteEdge(sess, normKey, "numberchecker", ncKey, "");
              routeOut.poolSize = poolArr.length || 1;
              routeOut.providerHint = ncKey.providerHint || "auto";
              routeOut.providerLabel = ncKey.providerHint === "cloud" ? "NumberChecker.cloud" : "NumberChecker";
              return jsonResponse(routeOut);
            }
            const gasNc = await gas283(gasUrl, params, 30000);
            return jsonResponse(gasNc);
          }
          const order = (desiredProv && desiredProv !== "auto")
            ? (sess.engines || []).filter(p => p === desiredProv)
            : (sess.engines || []);
          for (const eng of order) {
            const kObj = selectHealthyPoolKeyEdge(sess, eng);
            if (kObj) return jsonResponse(buildPublicRouteEdge(sess, normKey, eng, kObj, ""));
          }
          return jsonResponse({
            status: "no_api_key",
            errorCode: "NO_ELIGIBLE_PROVIDER",
            reason: "no_eligible_provider",
            message: "No assigned API key is available. Check assignments and status in Admin Sheet."
          });
        }

        const attemptId = String(params.attemptId || "").trim();
        const attKey = normKey + "|" + attemptId;
        let att = attemptId ? edgeAttempts.get(attKey) : null;
        if (!att || params.resetExhaustedAttempt) {
          att = {
            id: attemptId,
            order: (sess.engines || []).slice(),
            index: 0,
            tried: [],
            usable: 0,
            done: false,
            updatedAt: Date.now()
          };
          if (attemptId) {
            edgeAttempts.set(attKey, att);
            if (edgeAttempts.size > 3000) {
              const oldest = edgeAttempts.keys().next().value;
              if (oldest) edgeAttempts.delete(oldest);
            }
          }
        }

        if (params.failedApiId && (sess.engines||[]).some(name=>getEffectiveProviderPoolEdge(sess,name).some(k=>k.id===params.failedApiId))) {
          edgeKeyCooldowns.set(String(params.failedApiId).trim(), Date.now() + 90000);
        }

        if (action === "finishproviderattempt") {
          if (att.done) return jsonResponse({ status: "attempt_complete", usableResults: att.usable || 0 });
          if (att.order[att.index] === desiredProv) {
            if (Number(params.usableResults) > 0) {
              att.done = true;
              att.usable = Math.floor(Number(params.usableResults));
              return jsonResponse({ status: "attempt_complete", usableResults: att.usable });
            } else {
              att.tried.push(desiredProv);
              att.index++;
            }
          }
        }

        if (att.done) {
          return jsonResponse({ status: "attempt_complete", usableResults: att.usable || 0 });
        }

        for (; att.index < att.order.length; att.index++) {
          const eng = att.order[att.index];
          const kObj = selectHealthyPoolKeyEdge(sess, eng, params.failedKeyRow, params.failedApiId);
          if (kObj) {
            return jsonResponse(buildPublicRouteEdge(sess, normKey, eng, kObj, attemptId));
          }
          if (!att.tried.includes(eng)) att.tried.push(eng);
        }

        return jsonResponse({
          status: "no_api_key",
          errorCode: "PROVIDER_FAILOVER_EXHAUSTED",
          reason: "provider_failover_exhausted",
          message: "All assigned providers failed or returned no usable results."
        });
      }

      if (action === "providerrequeststatus" || action === "reportapiusage") {
        return jsonResponse({ status: action === "providerrequeststatus" ? "request_missing" : "ok", serverAccounted: true });
      }

      // 2. High-Concurrency Edge Provider Proxy (Scrappa, Serper, Google Maps)
      const provider = normalizeProvider(params.provider || params.apiProvider || "");
      const isEdgeSupportedProvider = ["scrappa", "serper", "googlemaps"].includes(provider);

      // 2A. Edge-Accelerated NumberChecker.cloud & NumberChecker.AI WhatsApp Verification Proxy
      if (action === "providerproxy" && provider === "numberchecker" && normKey && deviceId) {
        if(!await claim283(env,normKey,deviceId,params.permit||''))return jsonResponse({status:'denied'},403);
        try{
        const edgeStartMs = Date.now();
        let sRes = await ensureEdgeSession(gasUrl, edgeSecret, normKey, deviceId,false,env);
        if(isScale&&!sRes.ok)return jsonResponse(sRes.errorResponse);
        let sess = sRes.ok ? sRes.sess : null;
        let ncKeyObj = sess ? selectHealthyPoolKeyEdge(sess, "numberchecker") : null;
        if (!isScale && !ncKeyObj && edgeWaPoolCache.pool.length && Date.now() < edgeWaPoolCache.expiresAt) {
          ncKeyObj = edgeWaPoolCache.pool[0];
        }
        const sessionSyncMs = Date.now() - edgeStartMs;
        if (ncKeyObj && ncKeyObj.apiKey) {
          const op = String(params.operation || params.op || "").trim();
          const payload = (params.payload && typeof params.payload === "object") ? params.payload : {};
          const ncCloudBase = "https://api.numberchecker.cloud/api/v1";
          const ncAiBase = "https://api.numberchecker.ai";
          const rawSource = String(payload.serviceSlug || payload.service_slug || payload.taskType || payload.task_type || ncKeyObj.sourceId || "whatsapp-checker").trim();
          const cloudSlug = mapCloudServiceSlugEdge(rawSource);
          const aiTaskType = /^(ws|ws_business|ws_active|ws_avatar)$/i.test(rawSource) ? rawSource.toLowerCase() : (cloudSlug === "ws-business" ? "ws_business" : "ws");

          if (op === "createTask" || op === "submitTask" || op === "runActor") {
            const rawList = Array.isArray(payload.numbers) ? payload.numbers : String(payload.numbers || payload.input || "").split(/[\r\n,;]+/);
            const defaultCc = String(payload.countryCode || payload.country_cc || payload.dialCode || "91").replace(/\D+/g, "") || "91";
            const preNormalized = [];
            for (const item of rawList) {
              const e164 = normalizeNumberCheckerPhoneEdge(item, defaultCc);
              if (e164) preNormalized.push(e164);
            }
            const uniformBatch = enforceUniformDigitLengthBatchEdge(preNormalized, defaultCc);
            const normalizedNums = uniformBatch.uniformE164;
            if (normalizedNums.length < 2000) {
              return jsonResponse({
                status: "provider_error",
                errorCode: "MIN_2000_REQUIRED",
                httpStatus: 400,
                message: `WhatsApp number verification requires at least 2,000 phone numbers (submitted: ${normalizedNums.length}). You can also verify in bulk from the Scraping History section.`
              });
            }

            // Enforce User Purchased / Available Credit Rate Limit
            if(currentWallet){
          sess.unlimited=!!currentWallet.unlimited;
          edgeLiveCredits.set(normKey,currentWallet.balance);
          setWallet(sess,currentWallet);
        }
        const liveCred = sess.unlimited ? UNLIMITED_USAGE_LIMIT : Number(edgeLiveCredits.get(normKey) ?? sess.availableCredit ?? 0);
            if (!sess.unlimited && liveCred < normalizedNums.length) {
              return jsonResponse({
                status: "credits_exhausted",
                errorCode: "LICENSE_CREDIT_EXHAUSTED",
                reason: "licence_credit_exhausted",
                httpStatus: 402,
                message: `Credit limit exceeded: Your Available Credit is ${liveCred}, which is less than the ${normalizedNums.length} phone numbers requested.`
              });
            }

            // NumberChecker.cloud uses digits-only lines + digits-only country_cc; NumberChecker.AI uses E.164 (+country_cc...)
            const cloudNumbersTxt = normalizedNums.map(n => String(n || "").replace(/^\+/, "")).join("\n") + "\n";
            const aiNumbersTxt = normalizedNums.join("\n") + "\n";
            const idemKey = "pl-nc-" + Date.now() + "-" + Math.random().toString(36).slice(2, 9);
            const cloudFields = {
              service_slug: cloudSlug,
              country_cc: defaultCc,
              compliance_confirm: "1"
            };
            if (cloudSlug === "ws-days" || cloudSlug === "ws-senior") {
              cloudFields.file_type = String(payload.file_type || "phone");
              cloudFields.days = String(payload.days || "30");
            } else if (payload.days) {
              cloudFields.days = String(payload.days);
            }

            // 1. Try NumberChecker.cloud (https://api.numberchecker.cloud/api/v1/jobs) first
            let res = await fetchNumberCheckerMultipartEdge(
              ncCloudBase + "/jobs",
              ncKeyObj.apiKey,
              cloudFields,
              { fieldName: "file", fileName: "numbers.txt", contentType: "text/plain; charset=utf-8", content: cloudNumbersTxt },
              { "Idempotency-Key": idemKey }
            );
            let outTaskData = null;
            if (res && res.ok && res.data && typeof res.data === "object") {
              const cData = (res.data.job && typeof res.data.job === "object") ? res.data.job : ((res.data.data && typeof res.data.data === "object") ? res.data.data : res.data);
              const cJobId = cData.job_id || cData.id || cData.task_id;
              if (cJobId) {
                outTaskData = Object.assign({}, cData, {
                  task_id: "cloud:" + String(cJobId),
                  job_id: cJobId,
                  providerMode: "numberchecker.cloud",
                  service_slug: cloudSlug,
                  submittedNumbers: normalizedNums.length
                });
              }
            }
            if (!outTaskData && (!res || res.httpStatus === 401 || res.httpStatus === 403 || res.httpStatus === 404)) {
              // 2. Fallback to NumberChecker.AI (https://api.numberchecker.ai/v1/tasks)
              const aiRes = await fetchNumberCheckerMultipartEdge(
                ncAiBase + "/v1/tasks",
                ncKeyObj.apiKey,
                { task_type: aiTaskType },
                { fieldName: "file", fileName: "numbers.txt", contentType: "text/plain; charset=utf-8", content: aiNumbersTxt }
              );
              if (aiRes && aiRes.ok) {
                res = aiRes;
                const createdObj = (aiRes.data && aiRes.data.data && typeof aiRes.data.data === "object") ? aiRes.data.data : (aiRes.data || {});
                outTaskData = Object.assign({}, createdObj, {
                  providerMode: "numberchecker.ai",
                  submittedNumbers: normalizedNums.length,
                  taskType: aiTaskType
                });
              }
            }
            if (!res || !res.ok || !outTaskData) {
              const rawErr = redactSecret((res && res.message) || "NumberChecker job creation failed.", ncKeyObj.apiKey);
              const httpSt = (res && res.httpStatus) || 0;
              return jsonResponse({
                status: "provider_error",
                errorCode: (res && res.errorCode) || ("HTTP_" + httpSt),
                provider: "numberchecker",
                apiId: ncKeyObj.id,
                keyRow: ncKeyObj.row,
                httpStatus: httpSt,
                message: rawErr,
                debugTrace: {
                  handledBy: "cloudflare_edge_v57",
                  stage: "createTask_POST_jobs",
                  sessionSyncMs,
                  apiId: ncKeyObj.id,
                  keyRow: ncKeyObj.row,
                  upstreamUrl: (res && res.url) || (ncCloudBase + "/jobs"),
                  upstreamHttpStatus: httpSt,
                  upstreamElapsedMs: (res && res.elapsedMs) || 0,
                  submittedNumbers: normalizedNums.length,
                  majorityDigitLength: uniformBatch.majorityLen,
                  autoFixedOutliers: uniformBatch.correctedCount,
                  droppedMalformed: uniformBatch.droppedCount,
                  countryCc: defaultCc,
                  serviceSlug: cloudSlug,
                  rawPreview: redactSecret((res && res.rawPreview) || "", ncKeyObj.apiKey)
                }
              });
            }

            accumulateEdgeDelta(normKey, "numberchecker", ncKeyObj.id, 1, normalizedNums.length);
            // Provider usage is separate from new lead debits.
            outTaskData.debugTrace = {
              handledBy: "cloudflare_edge_v57",
              stage: "createTask_OK",
              sessionSyncMs,
              apiId: ncKeyObj.id,
              keyRow: ncKeyObj.row,
              upstreamUrl: (res && res.url) || (ncCloudBase + "/jobs"),
              upstreamHttpStatus: res.httpStatus,
              upstreamElapsedMs: res.elapsedMs || 0,
              submittedNumbers: normalizedNums.length,
              countryCc: defaultCc,
              serviceSlug: cloudSlug
            };
            return jsonResponse({
              status: "ok",
              secureProxy: true,
              provider: "numberchecker",
              apiId: ncKeyObj.id,
              keyRow: ncKeyObj.row,
              operation: op,
              httpStatus: res.httpStatus,
              data: outTaskData,
              debugTrace: outTaskData.debugTrace,
              serverAccounted: true,
              creditsConsumed: 0,
              account: sess.snapshot || null
            });
          }

          if (op === "getTask" || op === "pollTask" || op === "getRun") {
            const taskId = String(payload.taskId || payload.task_id || payload.runId || "").trim();
            if (!taskId) return jsonResponse({ status: "provider_error", httpStatus: 400, message: "task_id is required." });

            if (taskId.startsWith("cloud:") || payload.providerMode === "numberchecker.cloud") {
              const rawJobId = taskId.replace(/^cloud:/i, "").trim();
              const res = await fetchUpstreamProvider(ncCloudBase + "/jobs/" + encodeURIComponent(rawJobId), {
                method: "GET",
                headers: { "Authorization": "Bearer " + ncKeyObj.apiKey, "X-API-Key": ncKeyObj.apiKey, "Accept": "application/json" }
              });
              if (!res || !res.ok) {
                return jsonResponse({ status: "provider_error", provider: "numberchecker", httpStatus: (res && res.httpStatus) || 0, message: redactSecret(res && res.message, ncKeyObj.apiKey) });
              }
              const jobObj = (res.data && res.data.job && typeof res.data.job === "object") ? res.data.job : ((res.data && res.data.data && typeof res.data.data === "object") ? res.data.data : (res.data || {}));
              const rawSt = String(jobObj.status || "").toLowerCase();
              const dlReady = jobObj.download_available === true || rawSt === "filtered" || rawSt === "completed" || rawSt === "exported" || rawSt === "finished" || rawSt === "done" || rawSt === "ready" || rawSt === "success" || Number(jobObj.progress || 0) >= 100;
              const dlUrlTxt = ncCloudBase + "/jobs/" + encodeURIComponent(rawJobId) + "/download?format=txt_numbers";
              const dlUrlDefault = ncCloudBase + "/jobs/" + encodeURIComponent(rawJobId) + "/download";
              let items = [];
              let dlTrace = null;
              if (dlReady && !payload.skipDownload) {
                // Always try ?format=txt_numbers FIRST because /download without format returns binary .xlsx!
                const txtResp = await fetchUpstreamProvider(dlUrlTxt, {
                  method: "GET",
                  headers: { "Authorization": "Bearer " + ncKeyObj.apiKey, "X-API-Key": ncKeyObj.apiKey }
                });
                const isTxtPlain = txtResp && txtResp.ok && typeof txtResp.data === "string" && !txtResp.data.startsWith("PK\u0003\u0004");
                dlTrace = {
                  downloadUrl: dlUrlTxt,
                  httpStatus: txtResp ? txtResp.httpStatus : 0,
                  elapsedMs: txtResp ? txtResp.elapsedMs : 0,
                  contentType: txtResp ? txtResp.contentType : "",
                  isPlainText: !!isTxtPlain
                };
                if (isTxtPlain) {
                  items = parseNumberCheckerTextEdge(txtResp.data);
                  dlTrace.parsedItemsCount = items.length;
                } else if (txtResp && txtResp.ok && Array.isArray(txtResp.data)) {
                  items = txtResp.data;
                  dlTrace.parsedItemsCount = items.length;
                } else {
                  const defResp = await fetchUpstreamProvider(dlUrlDefault, {
                    method: "GET",
                    headers: { "Authorization": "Bearer " + ncKeyObj.apiKey, "X-API-Key": ncKeyObj.apiKey }
                  });
                  if (defResp && defResp.ok && defResp.data && typeof defResp.data === "string" && !defResp.data.startsWith("PK\u0003\u0004")) {
                    items = parseNumberCheckerTextEdge(defResp.data);
                  } else if (!items.length) {
                    const gasUnzip = await gas283(gasUrl, params, 35000).catch(() => null);
                    if (gasUnzip && gasUnzip.status === "ok" && gasUnzip.data && Array.isArray(gasUnzip.data.items)) {
                      items = gasUnzip.data.items;
                    }
                  }
                  dlTrace.parsedItemsCount = items.length;
                }
              }
              const getTaskDebug = {
                handledBy: "cloudflare_edge_v57",
                stage: dlReady ? "getTask_EXPORTED" : "getTask_POLLING",
                jobId: rawJobId,
                jobStatus: rawSt || "processing",
                downloadAvailable: !!jobObj.download_available,
                pollElapsedMs: res.elapsedMs || 0,
                downloadTrace: dlTrace,
                itemsCount: items.length
              };
              return jsonResponse({
                status: "ok",
                secureProxy: true,
                provider: "numberchecker",
                apiId: ncKeyObj.id,
                keyRow: ncKeyObj.row,
                operation: op,
                httpStatus: res.httpStatus,
                data: Object.assign({}, jobObj, {
                  task_id: "cloud:" + rawJobId,
                  job_id: rawJobId,
                  providerMode: "numberchecker.cloud",
                  isFilteredActiveList: true,
                  status: dlReady ? "exported" : (rawSt || "processing"),
                  result_url: dlUrlTxt,
                  items,
                  debugTrace: getTaskDebug
                }),
                debugTrace: getTaskDebug,
                returnedResultCount: items.length,
                rawProviderResultCount: items.length,
                serverAccounted: true
              });
            }

            const res = await fetchNumberCheckerMultipartEdge(ncAiBase + "/v1/gettasks", ncKeyObj.apiKey, { task_id: taskId }, null);
            if (!res || !res.ok) {
              return jsonResponse({ status: "provider_error", provider: "numberchecker", httpStatus: (res && res.httpStatus) || 0, message: redactSecret(res && res.message, ncKeyObj.apiKey) });
            }
            const statusObj = (res.data && res.data.data && typeof res.data.data === "object") ? res.data.data : (res.data || {});
            const taskStatus = String(statusObj.status || "").toLowerCase();
            const resultUrl = String(statusObj.result_url || statusObj.resultUrl || "").trim();
            let items = Array.isArray(statusObj.items) ? statusObj.items : [];
            if (taskStatus === "exported" && resultUrl && !items.length && !payload.skipDownload) {
              if (/\.(zip|xlsx)(\?|$)/i.test(resultUrl)) {
                const gasUnzip = await gas283(gasUrl, params, 25000);
                if (gasUnzip && gasUnzip.status === "ok") return jsonResponse(gasUnzip);
              } else {
                const dlResp = await fetchUpstreamProvider(resultUrl, { method: "GET", headers: { "X-API-Key": ncKeyObj.apiKey, "Authorization": "Bearer " + ncKeyObj.apiKey } });
                if (dlResp && dlResp.ok && dlResp.data) {
                  items = typeof dlResp.data === "string" ? parseNumberCheckerTextEdge(dlResp.data) : (Array.isArray(dlResp.data) ? dlResp.data : []);
                }
              }
            }
            return jsonResponse({
              status: "ok",
              secureProxy: true,
              provider: "numberchecker",
              keyRow: ncKeyObj.row,
              operation: op,
              httpStatus: res.httpStatus,
              data: Object.assign({}, statusObj, { status: taskStatus || statusObj.status, result_url: resultUrl, items }),
              returnedResultCount: items.length,
              rawProviderResultCount: items.length,
              serverAccounted: true
            });
          }

          if (op === "getTaskResult" || op === "downloadResult") {
            let dlUrl = String(payload.resultUrl || payload.result_url || "").trim();
            const tId = String(payload.taskId || payload.task_id || "").trim();
            if (!dlUrl && tId.startsWith("cloud:")) {
              const rawJobId = tId.replace(/^cloud:/i, "").trim();
              dlUrl = ncCloudBase + "/jobs/" + encodeURIComponent(rawJobId) + "/download?format=txt_numbers";
            }
            if (!dlUrl) return jsonResponse({ status: "provider_error", httpStatus: 400, message: "result_url is required." });
            if (/\.(zip|xlsx)(\?|$)/i.test(dlUrl)) {
              const gasUnzip = await gas283(gasUrl, params, 25000);
              if (gasUnzip && gasUnzip.status === "ok") return jsonResponse(gasUnzip);
            }
            const dlResp = await fetchUpstreamProvider(dlUrl, { method: "GET", headers: { "Authorization": "Bearer " + ncKeyObj.apiKey, "X-API-Key": ncKeyObj.apiKey } });
            const items = (dlResp && dlResp.ok && dlResp.data)
              ? (typeof dlResp.data === "string" ? parseNumberCheckerTextEdge(dlResp.data) : (Array.isArray(dlResp.data) ? dlResp.data : []))
              : [];
            return jsonResponse({
              status: "ok",
              secureProxy: true,
              provider: "numberchecker",
              keyRow: ncKeyObj.row,
              operation: op,
              httpStatus: (dlResp && dlResp.httpStatus) || 200,
              data: { status: "exported", isFilteredActiveList: /numberchecker\.cloud/i.test(dlUrl), result_url: dlUrl, items },
              returnedResultCount: items.length,
              rawProviderResultCount: items.length,
              serverAccounted: true
            });
          }

          if (op === "getBalance" || op === "balance" || op === "validateKey" || op === "testKey") {
            const testRes = await fetchUpstreamProvider(ncCloudBase + "/test", { method: "GET", headers: { "Authorization": "Bearer " + ncKeyObj.apiKey, "X-API-Key": ncKeyObj.apiKey } });
            const balRes = await fetchUpstreamProvider(ncCloudBase + "/balance", { method: "GET", headers: { "Authorization": "Bearer " + ncKeyObj.apiKey, "X-API-Key": ncKeyObj.apiKey } });
            if (balRes && balRes.ok) {
              return jsonResponse({
                status: "ok",
                secureProxy: true,
                provider: "numberchecker",
                providerMode: "numberchecker.cloud",
                apiId: ncKeyObj.id,
                keyRow: ncKeyObj.row,
                operation: op,
                httpStatus: 200,
                data: Object.assign({}, redactSecret(balRes.data, ncKeyObj.apiKey) || {}, {
                  providerMode: "numberchecker.cloud",
                  apiId: ncKeyObj.id,
                  keyValid: true,
                  user: (testRes && testRes.ok && testRes.data && testRes.data.user) || null
                }),
                serverAccounted: true
              });
            }
            const aiRes = await fetchUpstreamProvider(ncAiBase + "/v1/balance", { method: "GET", headers: { "X-API-Key": ncKeyObj.apiKey } });
            return jsonResponse({
              status: aiRes && aiRes.ok ? "ok" : "provider_error",
              secureProxy: true,
              provider: "numberchecker",
              providerMode: "numberchecker.ai",
              apiId: ncKeyObj.id,
              keyRow: ncKeyObj.row,
              operation: op,
              httpStatus: (aiRes && aiRes.httpStatus) || 0,
              data: Object.assign({}, redactSecret(aiRes && aiRes.data, ncKeyObj.apiKey) || {}, {
                providerMode: "numberchecker.ai",
                apiId: ncKeyObj.id,
                keyValid: !!(aiRes && aiRes.ok)
              }),
              serverAccounted: true
            });
          }
        }
        }finally{await finish283(env,normKey,params.permit,0)}
      }

      if (action === "providerproxy" && isEdgeSupportedProvider && normKey && deviceId) {
        const session=await ensureEdgeSession(gasUrl,edgeSecret,normKey,deviceId,false,env);
        if(!session.ok)return jsonResponse(session.errorResponse);
        const sess=session.sess;
        if(currentWallet){
          sess.unlimited=!!currentWallet.unlimited;
          edgeLiveCredits.set(normKey,currentWallet.balance);
          setWallet(sess,currentWallet);
        }
        const liveCred = sess.unlimited ? UNLIMITED_USAGE_LIMIT : Number(edgeLiveCredits.get(normKey) ?? sess.availableCredit ?? 0);
        if (!sess.unlimited && liveCred <= 0) {
          return jsonResponse({
            status: "credits_exhausted",
            errorCode: "LICENSE_CREDIT_EXHAUSTED",
            reason: "licence_credit_exhausted",
            message: "No Available Credit. Buy Credits to continue."
          });
        }

        const isCentralUser = String(sess.apiMode || "").toLowerCase() === "central";
        if (isCentralUser && !sess.verifiedD1Profile && (!edgeCentralPools || !edgeCentralPools[provider] || !edgeCentralPools[provider].length)) {
          await ensureEdgePhoneMirror(gasUrl, edgeSecret, ctx, false);
        }
        if(!Array.isArray(sess.engines)||!sess.engines.includes(provider))return jsonResponse({status:"denied",reason:"unassigned_route"},403);
        const rawPool = getEffectiveProviderPoolEdge(sess, provider);
        const now = Date.now();
        const ready = [];
        const soft = [];
        const readyOver80 = [];
        for (const k of rawPool) {
          const lim = Number(k.limit || UNLIMITED_USAGE_LIMIT);
          const usedNow = Math.max(Number(k.usage || 0), edgeCentralKeyUsage.get(k.id) || 0);
          const finiteLim = lim > 0 && lim < UNLIMITED_USAGE_LIMIT;
          if (isCentralUser && finiteLim && usedNow >= lim) {
            triggerCentralPoolAlertEdge(gasUrl, edgeSecret, ctx, k.id, provider, "100%", usedNow, lim, "");
            continue;
          }
          const coolUntil = edgeKeyCooldowns.get(k.id) || 0;
          if (coolUntil > now) {
            soft.push(k);
          } else if (isCentralUser && finiteLim && (usedNow / lim) >= 0.8) {
            triggerCentralPoolAlertEdge(gasUrl, edgeSecret, ctx, k.id, provider, "80%", usedNow, lim, "");
            readyOver80.push(k);
          } else {
            ready.push(k);
          }
        }
        if (!ready.length && readyOver80.length) ready.push(...readyOver80);
        const pool = ready.length ? ready : soft;
        if (!pool.length) {
          for (const alt of (sess.engines || [])) {
            if (alt !== provider && sess.pools && sess.pools[alt] && sess.pools[alt].length) {
              const ak = sess.pools[alt][0];
              return jsonResponse({
                status: "configuration_error",
                errorCode: "ROUTE_CHANGED",
                reason: "route_changed",
                message: "Switched to next healthy engine.",
                nextRoute: {
                  status: "ok",
                  provider: alt,
                  managedRouting: true,
                  secureProxy: true,
                  providerContract: "user_assigned_secure_proxy_v4",
                  keyRow: ak.row,
                  apiId: ak.id,
                  attemptId: params.attemptId
                }
              });
            }
          }
          return jsonResponse({
            status: "no_api_key",
            errorCode: "PROVIDER_FAILOVER_EXHAUSTED",
            reason: "provider_failover_exhausted",
            message: "All assigned providers failed or returned no usable results."
          });
        }

        const cursor = (edgeRoundRobin.get(provider) || 0);
        edgeRoundRobin.set(provider, cursor + 1);
        let cap = provider === "scrappa" ? 200 : 20;
        if (sess.maxResultsPerRequest !== "unlimited" && Number(sess.maxResultsPerRequest) > 0) {
          cap = Math.min(cap, Number(sess.maxResultsPerRequest));
        }
        if (!sess.unlimited && Number.isFinite(liveCred) && liveCred > 0 && liveCred < cap) {
          cap = Math.max(1, Math.floor(liveCred));
        }

        if(!await claim283(env,normKey,deviceId,params.permit||''))return jsonResponse({status:'denied',message:'Search reservation required.'},403);
        let returned283=0;
        try{
        const maxKeyTries = params.autoRotateKey ? Math.min(5, pool.length) : 1;
        let chosen = pool[cursor % pool.length];
        let response = null;
        let lastCode = "PROVIDER_UNAVAILABLE";
        let totalAttempts = 0;

        for (let kt = 0; kt < maxKeyTries; kt++) {
          chosen = pool[(cursor + kt) % pool.length];
          const spec = buildProviderRequestSpec(provider, params.operation, params.payload, chosen.apiKey, cap);
          const started285=Date.now();
          try{response = await fetchUpstreamProvider(spec.url, spec.options);}
          finally{localOps285.tries++;localOps285.ms+=Date.now()-started285;}
          if(response?.ok)localOps285.ok++;
          if(chosen.limit>0&&chosen.limit<UNLIMITED_USAGE_LIMIT&&Number.isFinite(Number(chosen.usage))){
            localOps285.remaining=Math.max(0,chosen.limit-Number(chosen.usage)-1);
            localOps285.at=Date.now();
          }else{delete localOps285.remaining;delete localOps285.at;}
          totalAttempts++;
          if (response && response.ok) break;
          lastCode = classifyProviderFailure(response);
          const coolMs = lastCode === "PROVIDER_AUTH" ? 180000 : (lastCode === "PROVIDER_RATE_LIMIT" ? 45000 : 20000);
          edgeKeyCooldowns.set(chosen.id, Date.now() + coolMs);
          accumulateEdgeDelta(normKey, provider, chosen.id, 1, 0);
        }

        if (!response || !response.ok) {
          let nextRoute = null;
          for (const altEng of (sess.engines || [])) {
            if (altEng !== provider && sess.pools && sess.pools[altEng] && sess.pools[altEng].length) {
              const ak2 = sess.pools[altEng][0];
              nextRoute = {
                status: "ok",
                provider: altEng,
                managedRouting: true,
                secureProxy: true,
                providerContract: "user_assigned_secure_proxy_v4",
                keyRow: ak2.row,
                apiId: ak2.id,
                attemptId: params.attemptId
              };
              break;
            }
          }
          const cleanMsg = redactSecret(response && response.message, chosen.apiKey);
          if (ctx && typeof ctx.waitUntil === "function") {
            ctx.waitUntil(gas283(gasUrl, {
              action: "logApiError",
              key: normKey,
              deviceId,
              userName: sess.userName || "",
              apiId: chosen.id,
              keyRow: chosen.row,
              provider,
              httpStatus: (response && response.httpStatus) || 0,
              errorCode: lastCode,
              upstreamError: cleanMsg,
              query: String((params.payload && (params.payload.query || (params.payload.body && params.payload.body.q))) || "")
            }, 12000).catch(() => null));
          }
          const errOut = {
            status: "provider_error",
            errorCode: lastCode,
            upstreamError: cleanMsg,
            serverLoggedError: true,
            httpStatus: (response && response.httpStatus) || 0,
            message: `Provider request failed (${lastCode}). ${cleanMsg || ""}`.trim(),
            requestId: params.requestId,
            provider,
            keyRow: chosen.row,
            apiId: chosen.id,
            serverAccounted: true,
            creditsConsumed: 0,
            apiCalls: totalAttempts || 1
          };
          if (nextRoute) errOut.nextRoute = nextRoute;
          return jsonResponse(errOut);
        }

        let counted;
        try {
          counted = trimAndCountProviderResults(provider, params.operation, response.data, cap, params.payload);
          if(v19 && (provider==='serper'||provider==='scrappa')){
            counted.data=extractPage19(provider,counted.data,params.payload);
            counted.count=counted.data.entries19.length;
          }
          returned283=Math.max(0,Number(counted.count)||0);
        } catch (e) {
          return jsonResponse({
            status: "provider_error",
            errorCode: "PROVIDER_RESPONSE_INVALID",
            message: "Provider returned an unsupported result shape.",
            requestId: params.requestId,
            provider,
            keyRow: chosen.row,
            apiId: chosen.id
          });
        }

        const nextLiveUsed = Math.max(Number(chosen.usage || 0), edgeCentralKeyUsage.get(chosen.id) || 0) + 1;
        edgeCentralKeyUsage.set(chosen.id, nextLiveUsed);
        const chosenLim = Number(chosen.limit || UNLIMITED_USAGE_LIMIT);
        if (isCentralUser && chosenLim > 0 && chosenLim < UNLIMITED_USAGE_LIMIT) {
          const ratio = nextLiveUsed / chosenLim;
          if (ratio >= 1.0) triggerCentralPoolAlertEdge(gasUrl, edgeSecret, ctx, chosen.id, provider, "100%", nextLiveUsed, chosenLim, "");
          else if (ratio >= 0.8) triggerCentralPoolAlertEdge(gasUrl, edgeSecret, ctx, chosen.id, provider, "80%", nextLiveUsed, chosenLim, "");
        }
        const delta = accumulateEdgeDelta(normKey, provider, chosen.id, 1, counted.rawCount);
        if ((delta.totalCalls >= 25 || (Date.now() - delta.firstAt >= 35000)) && ctx && typeof ctx.waitUntil === "function") {
          ctx.waitUntil(flushEdgeDeltaToGas(gasUrl, edgeSecret, normKey, normKey));
        }

        const outSnap = Object.assign({}, sess.snapshot || {});
        if (!sess.unlimited) {
          outSnap.availableCredit = liveCred;
          outSnap.structuredCredit = liveCred;
          outSnap.googleMapsCredit = liveCred;
        }
        return jsonResponse({
          status: "ok",
          secureProxy: true,
          httpStatus: response.httpStatus,
          data: redactSecret(counted.data, chosen.apiKey),
          requestId: params.requestId,
          provider,
          keyRow: chosen.row,
          apiId: chosen.id,
          serverAccounted: true,
          creditsConsumed: 0,
          apiCalls: 1,
          rawProviderResultCount: counted.rawCount,
          returnedResultCount: counted.count,
          account: outSnap
        });
        }finally{await finish283(env,normKey,params.permit,returned283)}
      }

      // 3. Instant Edge Deduplicated Error Logging (0ms response + background flush)
      if (action === "logapierror") {
        const dedupKey = `${normKey}|${params.apiId || ""}|${params.errorCode || ""}`;
        const lastLogAt = edgeErrorLogDedup.get(dedupKey) || 0;
        if (Date.now() - lastLogAt > 240000 && ctx && typeof ctx.waitUntil === "function") {
          edgeErrorLogDedup.set(dedupKey, Date.now());
          ctx.waitUntil(gas283(gasUrl, params, 15000).catch(() => null));
        }
        return jsonResponse({ status: "ok", edgeLogged: true });
      }

      // Report only the durable, deduplicated additions supplied by the result store.
      if(action==='reportleadmetrics' && normKey){
        const saved=Number(params.rawUniqueAdded??params.uniqueAdded??0);
        const debit=params.deductUniqueCredit===false?0:Number(params.creditToDeduct??saved);
        if(!Number.isSafeInteger(saved)||!Number.isSafeInteger(debit)||saved<0||saved>50000||debit<0||debit>saved|| (debit&&!params.eventId))
          return jsonResponse({status:'invalid',message:'Invalid saved lead count or event'},400);
        params.creditToDeduct=debit;
        params.edgeSecret=edgeSecret;
        const pendingDelta = edgeMetricsDeltas.get(normKey);
        const mergedParams = Object.assign({}, params);
        if (pendingDelta && pendingDelta.totalCalls > 0) {
          mergedParams.edgeDelta = pendingDelta;
          edgeMetricsDeltas.delete(normKey);
        }
        const metricRes=await gas283(gasUrl,mergedParams,22000);
        if(metricRes?.status==='ok' && !metricRes.duplicateEvent && metricRes.creditDeducted>0)
          await recordCreditBurn7dKv(env,ctx,normKey,metricRes.creditDeducted,normKey);
        if(metricRes?.account && Number.isFinite(Number(metricRes.account.availableCredit)))edgeLiveCredits.set(normKey,Number(metricRes.account.availableCredit));
        return jsonResponse(metricRes);
      }

      // 5. Instant Edge-Accelerated Account Bootstrap / Licence Check (2ms response + background live Sheet sync!)
      if ((action === "accountbootstrap" || action === "getlicencestatus" || action === "check") && normKey && deviceId) {
        const bKey = normKey + "|" + deviceId;
        const cachedBoot = edgeBootstrapCache.get(bKey);
        const nowMs = Date.now();
        if (cachedBoot && cachedBoot.data && nowMs < cachedBoot.expiresAt) {
          const outBoot = Object.assign({}, cachedBoot.data, { serverTime: nowMs, edgeAccelerated: true });
          if (edgeLiveCredits.has(normKey)) {
            const lc = edgeLiveCredits.get(normKey);
            outBoot.availableCredit = lc;
            outBoot.structuredCredit = lc;
            outBoot.googleMapsCredit = lc;
            if (outBoot.route && typeof outBoot.route === "object") {
              outBoot.route = Object.assign({}, outBoot.route, { licenceCreditRemaining: lc });
            }
          }
          // Trigger silent background sync with Google Sheet if >4 seconds old so any +10 Sheet edit is picked up automatically!
          if (nowMs - cachedBoot.syncedAt > 4000 && ctx && typeof ctx.waitUntil === "function") {
            cachedBoot.syncedAt = nowMs;
            ctx.waitUntil((async () => {
              try {
                const freshRes = await gas283(gasUrl, params, 20000);
                if (freshRes && freshRes.status === "ok") {
                  const rawAvail = (freshRes.account && freshRes.account.availableCredit !== undefined)
                    ? freshRes.account.availableCredit
                    : (freshRes.availableCredit !== undefined ? freshRes.availableCredit : freshRes.structuredCredit);
                  if (rawAvail !== null && rawAvail !== undefined && rawAvail !== "" && Number.isFinite(Number(rawAvail))) {
                    edgeLiveCredits.set(normKey, Math.max(0, Number(rawAvail)));
                  }
                  edgeBootstrapCache.set(bKey, { data: freshRes, syncedAt: Date.now(), expiresAt: Date.now() + 25000 });
                } else if (freshRes && /^(expired|inactive|invalid|denied)$/i.test(String(freshRes.status || ""))) {
                  edgeBootstrapCache.delete(bKey);
                  edgeSessions.delete(bKey);
                }
              } catch (_) {}
            })());
          }
          if(isScale)setWallet(outBoot,await wallet(env,normKey));
          return jsonResponse(outBoot);
        }
      }



      // 5G. Serve Uploaded Notification Photo Directly from PL_KV (Fast Edge Image CDN!)

      // 5G2. Cloudflare India-Edge 2-Channel OTA Proxy (live + beta, SHA-256 passthrough + PL_KV resilience)
      if (action === "otaversion" || action === "otazip") {
        const ghRepo = String((env && env.OTA_GITHUB_REPO) || "sh491333-arch/pocketleads-ota").trim();
        const ghBranch = String((env && env.OTA_GITHUB_BRANCH) || "main").trim();
        const rawBase = "https://raw.githubusercontent.com/" + ghRepo + "/" + ghBranch;
        const rawChannel = String(params.channel || reqUrl.searchParams.get("channel") || "live").trim().toLowerCase();
        let channel = "live";
        if (rawChannel === "beta") {
          const betaTok = String(params.adminToken || reqUrl.searchParams.get("adminToken") || request.headers.get("X-Admin-Token") || "").trim();
          const saPhoneBeta = getSuperAdminPhoneEdge(env);
          const betaVer = await verifySignedAdminTokenEdge(edgeSecret, betaTok, saPhoneBeta, env);
          if(!betaVer?.ok)return jsonResponse({status:"denied",message:"Beta session required"},403);
          if (betaVer && betaVer.ok) {
            channel = "beta";
          }
        }
        const metaFile = (channel === "beta") ? "ota-version-beta.json" : "ota-version.json";
        const zipFile = (channel === "beta") ? "PocketLeads-beta.zip" : "PocketLeads-latest.zip";

        if (action === "otaversion") {
          const nowMs = Date.now();
          const chCache = edgeOtaMetaCacheByChannel[channel] || { data: null, expiresAt: 0 };
          const refresh=channel==='live'&&reqUrl.searchParams.get('refresh')==='1';
          if (!refresh && chCache.data && chCache.expiresAt > nowMs) {
            return jsonResponse(chCache.data);
          }
          try {
            const ghRes = await asset283(env,metaFile,refresh?0:60);
            if (ghRes.ok) {
              const meta = await ghRes.json();
              if(meta.channel!==channel)throw Error('Wrong release channel');
              const savedMode = (env && env.PL_KV) ? String((await env.PL_KV.get("ota_delivery_mode_v1")) || "popup").trim().toLowerCase() : "popup";
              meta.updateMode = (savedMode === "silent") ? "silent" : "popup";
              meta.channel = channel;
              meta.proxyZipUrl = reqUrl.origin + "/exec?action=otazip&channel=" + channel + "&v=" + encodeURIComponent(String(meta.buildId || meta.version || nowMs));
              if(channel==='beta') delete meta.apkDownloadUrl;
              else meta.apkDownloadUrl=reqUrl.origin+"/download/apk?fresh=1&v="+encodeURIComponent(String(meta.versionCode||meta.version||nowMs));
              liveMeta283(meta);
              edgeOtaMetaCacheByChannel[channel] = { data: meta, expiresAt: nowMs + 60000 };
              if (env && env.PL_KV && ctx && typeof ctx.waitUntil === "function") {
                ctx.waitUntil(kvPutJson(env, "ota_meta_" + channel + "_v1", meta, 86400));
              }
              return jsonResponse(meta);
            }
          } catch (_) {}
          if(refresh)return jsonResponse({status:'error',message:'Live refresh unavailable'},503);
          // Graceful PL_KV fallback if GitHub Raw is temporarily unreachable
          const kvMeta = (env && env.PL_KV) ? await kvGetJson(env, "ota_meta_" + channel + "_v1") : null;
          if (kvMeta) return jsonResponse(liveMeta283(kvMeta));
          return jsonResponse({ status: "error", message: "OTA version unavailable for channel: " + channel }, 502);
        }
        const zipRes = await asset283(env,zipFile,0);
        if (!zipRes.ok) return new Response("OTA ZIP unavailable", { status: 502, headers: CORS_HEADERS });
        return new Response(zipRes.body, {
          status: 200,
          headers: Object.assign({}, CORS_HEADERS, {
            "Content-Type": "application/zip",
            "Cache-Control": "private, no-store",
            "X-PocketLeads-OTA-Channel": channel
          })
        });
      }

      // 5G3. Authenticated OTA Delivery & Version Telemetry (stored in D1 pl_config as ota_u:<phone10>, zero schema migration)
      if (action === "otatelemetry") {
        const tPhone = normalizeIndianPhone10Edge(params.phone || normKey || "");
        const tDevId = String(params.deviceId || deviceId || "").trim().slice(0, 96);
        const tSess = String(params.sessionToken || request.headers.get("X-Session-Token") || "").trim();
        const tAdm = String(request.headers.get("X-Admin-Token") || params.adminToken || "").trim();
        if (!tPhone || tPhone.length !== 10 || !tDevId) {
          return jsonResponse({ status: "error", message: "Missing phone or deviceId" }, 400);
        }
        let tAuthOk = false;
        if (tAdm) {
          const tv = await verifySignedAdminTokenEdge(edgeSecret, tAdm, getSuperAdminPhoneEdge(env), env);
          if (tv && tv.ok && tv.phone10 === tPhone) tAuthOk = true;
        }
        if (!tAuthOk && tSess) {
          const sc = await verifyStrictSessionEdge(env, tPhone, tDevId, tSess);
          if (sc && sc.ok) {
            const lock = await getDeviceLockRecordEdge(env, tPhone);
            tAuthOk = boundSession(lock, tDevId, tSess);
          }
        }
        if (!tAuthOk) return jsonResponse({ status: "unauthorized", recorded: false }, 401);

        const allowedEvents = new Set(["heartbeat", "popup_shown", "popup_dismissed", "ota_updated", "ota_failed"]);
        const evRaw = String(params.event || "heartbeat").trim().toLowerCase();
        const evName = allowedEvents.has(evRaw) ? evRaw : "heartbeat";
        const nowMs = Date.now();
        const cfgKey = "ota_u:" + tPhone;
        if(!(env.DB||env.PL_D1))return jsonResponse({status:'unavailable',recorded:false},503);
        let prev = {};
        try {
          if (env && (env.DB || env.PL_D1)) {
            const row = await (env.DB || env.PL_D1).prepare("SELECT v FROM pl_config WHERE k=?").bind(cfgKey).first();
            if (row && row.v) prev = JSON.parse(row.v) || {};
          }
        } catch (_) { return jsonResponse({status:"error",recorded:false},503); }

        const cleanStr = (v, maxLen) => String(v == null ? "" : v).trim().slice(0, maxLen);
        const apkVersion = cleanStr(params.apkVersion, 24) || prev.apkVersion || "";
        const apkCode = Number(params.apkCode || prev.apkCode || 0) || 0;
        const otaVersion = cleanStr(params.otaVersion, 32) || apkVersion || prev.otaVersion || "";
        const installedBuildId = cleanStr(params.installedBuildId, 80);
        const targetVersion = cleanStr(params.targetVersion, 32);
        const targetBuildId = cleanStr(params.targetBuildId, 80);
        const mode = String(params.mode || "popup").trim().toLowerCase() === "silent" ? "silent" : "popup";
        const deviceModel = cleanStr(params.deviceModel, 48) || prev.deviceModel || "";
        const errMsg = cleanStr(params.error, 120);

        const nextRec = Object.assign({}, {
          phone10: tPhone,
          deviceId: tDevId,
          deviceModel,
          apkVersion,
          apkCode,
          otaVersion,
          installedBuildId,
          lastEvent: evName,
          lastEventAt: nowMs,
          lastSeenAt: nowMs
        });
        if(targetBuildId.startsWith("live|")&&targetVersion){
          nextRec.receivedBuildId=targetBuildId;
          nextRec.receivedAt=nowMs;
        }
        if (evName === "popup_shown") {
          nextRec.popupSeenAt = nowMs;
          nextRec.popupSeenVersion = targetVersion || otaVersion;
          nextRec.popupSeenBuildId = targetBuildId;
        } else if (evName === "popup_dismissed") {
          nextRec.dismissedAt = nowMs;
          nextRec.dismissedVersion = targetVersion || otaVersion;
        } else if (evName === "ota_updated") {
          nextRec.updatedAt = nowMs;
          nextRec.updatedVersion = targetVersion || otaVersion;
          nextRec.updatedBuildId = targetBuildId || installedBuildId;
          nextRec.updatedMode = mode;
          nextRec.lastError = "";
          nextRec.failedAt = 0;
        } else if (evName === "ota_failed") {
          nextRec.failedAt = nowMs;
          nextRec.lastError = errMsg || "ota_error";
          nextRec.failedVersion = targetVersion || "";
        }

        if (env && (env.DB || env.PL_D1)) {
          try {
            // Merge event-specific fields atomically so a heartbeat cannot erase a simultaneous popup report.
            await (env.DB || env.PL_D1).prepare("INSERT INTO pl_config(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=json_patch(pl_config.v,excluded.v) WHERE coalesce(json_extract(pl_config.v,'$.apkCode'),0)<=json_extract(excluded.v,'$.apkCode')").bind(cfgKey,JSON.stringify(nextRec)).run();
          } catch (_) {return jsonResponse({status:"error",recorded:false},503);}
        }
        return jsonResponse({ status: "ok", recorded: true, event: evName }, 200);
      }

      if (action === "getnotifimage") {
        const imgId = String(params.id || reqUrl.searchParams.get("id") || "").replace(/[^a-zA-Z0-9_-]/g, "");
        if (!imgId) return new Response("Not Found", { status: 404, headers: CORS_HEADERS });
        let dataUri = edgeNotifImgCache.get(imgId) || "";
        if (!dataUri && env && env.PL_KV) {
          const savedImg = await kvGetJson(env, "notif_img_" + imgId);
          if (savedImg && savedImg.dataUri) {
            dataUri = String(savedImg.dataUri);
            edgeNotifImgCache.set(imgId, dataUri);
          }
        }
        if (!dataUri) return new Response("Not Found", { status: 404, headers: CORS_HEADERS });
        const m = dataUri.match(/^data:(image\/[a-zA-Z0-9.+-]+);base64,(.+)$/);
        if (!m) return new Response("Invalid Image", { status: 400, headers: CORS_HEADERS });
        const binStr = atob(m[2]);
        const bytes = new Uint8Array(binStr.length);
        for (let i = 0; i < binStr.length; i++) bytes[i] = binStr.charCodeAt(i);
        return new Response(bytes, {
          status: 200,
          headers: Object.assign({}, CORS_HEADERS, {
            "Content-Type": m[1],
            "Cache-Control": "public, max-age=604800, immutable"
          })
        });
      }

      // 5H. Cloudflare PL_KV 7-Day Credit Usage History (Per-User Isolated + Super Admin All-Users Global Sum!)
      if (action === "getcreditusage7d") {
        const reqScope = String(params.scope || params.aggregate || reqUrl.searchParams.get("scope") || "").trim().toLowerCase();
        const wantAll = reqScope === "all" || reqScope === "global" || params.allUsers === true || params.allUsers === "1" || params.allUsers === 1;
        if (wantAll) {
          const saToken = String(request.headers.get("X-Super-Admin-Token") || params.adminToken || "").trim();
          const expectedSaPhone = getSuperAdminPhoneEdge(env);
          let isAuthorizedSa = false;
          if (saToken && expectedSaPhone) {
            const tokCheck = await verifySignedAdminTokenEdge(edgeSecret, saToken, expectedSaPhone, env);
            if (tokCheck && tokCheck.ok) isAuthorizedSa = true;
          }
          if (!isAuthorizedSa && edgeSecret && edgeSecret.length >= 8 && params.edgeSecret && String(params.edgeSecret).trim() === edgeSecret) {
            isAuthorizedSa = true;
          }
          if (!isAuthorizedSa) {
            return jsonResponse({ status: "unauthorized", message: "Super Admin authorization required for global usage." }, 403);
          }
          const globalRes = await getCreditUsage7dGlobalKv(env, gasUrl, edgeSecret);
          return jsonResponse(globalRes);
        }
        const targetK = String(params.targetPhone || params.phone || normKey || "").trim();
        const u7Edge = String(request.headers.get("X-Edge-Secret") || params.edgeSecret || "").trim();
        const u7Adm = String(request.headers.get("X-Admin-Token") || params.adminToken || "").trim();
        const u7Sess = String(params.sessionToken || request.headers.get("X-Session-Token") || "").trim();
        let u7Ok = !!(edgeSecret && timingSafeEqualEdge(u7Edge, edgeSecret));
        if (!u7Ok && u7Adm) {
          const tv = await verifySignedAdminTokenEdge(edgeSecret, u7Adm, getSuperAdminPhoneEdge(env), env);
          if (tv && tv.ok) u7Ok = true;
        }
        if (!u7Ok && targetK) {
          const sc = await verifyStrictSessionEdge(env, targetK, deviceId, u7Sess);
          if (sc && sc.ok) u7Ok = true;
        }
        if (!u7Ok) return jsonResponse({ status: "unauthorized", message: "Authorization required for credit usage." }, 401);
        const histRes = await getCreditUsage7dKv(env, targetK, normKey, gasUrl, edgeSecret);
        return jsonResponse(histRes);
      }

      // 5J. Device & FCM Push Registration (PL_KV + Async GAS Sync — Account-Isolated!)
      if (action === "registerpushdevice" || action === "unregisterpushdevice") {
        const devId = String(params.deviceId || deviceId || "").trim();
        if (env && env.PL_KV && devId) {
          const map = await scaleDevices(env);
          let edition=params.appFlavor;
          const bindingToken=String(params.sessionToken || request.headers.get('X-Session-Token') || '').trim();
          const bindingPhone=normalizeIndianPhone10Edge(params.phone||normKey||'');
          if(bindingPhone&&bindingToken){
            const binding=sessionEntry15(await getDeviceLockRecordEdge(env,bindingPhone),devId,bindingToken);
            edition=binding?.edition||edition;
          }
          const pushKey=edition==='admin'?devId+':admin':devId;
          const prevDev = map[pushKey] || null;
          let changed = true;
          if (action === "unregisterpushdevice") {
            if (!prevDev || !prevDev.phone10) {
              changed = false;
            } else {
              const urSess = String(params.sessionToken || request.headers.get("X-Session-Token") || "").trim();
              const urAdm = String(request.headers.get("X-Admin-Token") || params.adminToken || "").trim();
              let urOk = false;
              if (urAdm) {
                const tv = await verifySignedAdminTokenEdge(edgeSecret, urAdm, getSuperAdminPhoneEdge(env), env);
                if (tv && tv.ok) urOk = true;
              }
              if (!urOk) {
                const sc = await verifyStrictSessionEdge(env, prevDev.phone10, devId, urSess);
                if (sc?.ok && boundSession(await getDeviceLockRecordEdge(env,prevDev.phone10),devId,urSess)) urOk=true;
              }
              if (!urOk) {
                return jsonResponse({ status: "unauthorized", registered: false, message: "Session verification required to unregister device." }, 401);
              }
              delete map[pushKey];
            }
          } else {
            let nextPhone = normalizeIndianPhone10Edge(params.phone || normKey || "");
            if (nextPhone) {
              const rpSess = String(params.sessionToken || request.headers.get("X-Session-Token") || "").trim();
              const rpAdm = String(request.headers.get("X-Admin-Token") || params.adminToken || "").trim();
              let rpOk = false;
              if (rpAdm) {
                const tv = await verifySignedAdminTokenEdge(edgeSecret, rpAdm, getSuperAdminPhoneEdge(env), env);
                if (tv && tv.ok && tv.phone10 === nextPhone) rpOk = true;
              }
              if (!rpOk) {
                const sc = await verifyStrictSessionEdge(env, nextPhone, devId, rpSess);
                if(sc?.ok && rpSess){
                  const lock=await getDeviceLockRecordEdge(env,nextPhone);
                  rpOk=boundSession(lock,devId,rpSess);
                }
              }
              if(!rpOk)return jsonResponse({status:"unauthorized"},401);
            }
            if(!nextPhone && prevDev?.phone10)return jsonResponse({status:"unauthorized"},401);
            const nextToken = String(params.fcmToken || (prevDev && prevDev.fcmToken) || "");
            const nextPerm = String(params.permStatus || "granted");
            const nextVer = String(params.appVersion || "unknown");
            if (prevDev && prevDev.phone10 === nextPhone && prevDev.fcmToken === nextToken && prevDev.permStatus === nextPerm && prevDev.appVersion === nextVer) {
              changed = false;
            } else {
              if(nextToken)for(const [dk,entry] of Object.entries(map)) if(dk!==pushKey && entry.fcmToken===nextToken)delete map[dk];
              map[pushKey] = {
                deviceId: devId,
                phone10: nextPhone,
                fcmToken: nextToken,
                platform: String(params.platform || "android"),
                permStatus: nextPerm,
                appVersion: nextVer,
                updatedAt: new Date().toISOString()
              };
            }
          }
          if (changed && ctx && typeof ctx.waitUntil === "function") {
            if(isScale)await scaleRegister(env,pushKey,map[pushKey]);
            else ctx.waitUntil(kvPutJson(env, "push_devices_v1", map, 30 * 86400));
            ctx.waitUntil(gas283(gasUrl, {...params,sessionToken:"",adminToken:"",edgeSecret}, 15000).catch(() => {}));
          }
        }
        if (!devId) return jsonResponse({ status: "invalid", registered: false, message: "deviceId required" }, 400);
        if (!env || !env.PL_KV) {
          const gasReg = await gas283(gasUrl, params, 15000).catch(() => null);
          if (gasReg && gasReg.status === "ok") return jsonResponse({ status: "ok", deviceId: devId, registered: action === "registerpushdevice" });
          return jsonResponse({ status: "retry", deviceId: devId, registered: false, reason: "storage_unavailable" }, 503);
        }
        return jsonResponse({ status: "ok", deviceId: devId, registered: action === "registerpushdevice" });
      }

      // 5K. Zero-Wait Idempotent Credit Deduction Queue (Authenticated via Session Token or Edge Secret!)
      // 5I. Dedicated Phone Push Notification Feed (Strictly Separate from In-App Broadcasts!)
      if (action === "getphonepush") {
        const nowMs = Date.now();
        let rawList = null;
        if (edgePhonePushCache.data && edgePhonePushCache.expiresAt > nowMs) {
          rawList = edgePhonePushCache.data;
        } else if (env && env.PL_KV) {
          const kvP = isScale?JSON.parse((await env.DB.prepare("SELECT v FROM pl_config WHERE k='feed'").first())?.v||'null'):await kvGetJson(env,"phone_push_feed_v1");
          if (kvP && (!isScale||kvP.until>Date.now()) && Array.isArray(kvP.pushes)) {
            rawList = kvP.pushes;
            edgePhonePushCache = { data: rawList, expiresAt: nowMs + 45000 };
          }
        }
        if (!rawList) {
          const gRes = await gas283(gasUrl, { action: "getPhonePush", edgeSecret: edgeSecret }, 15000);
          rawList = (gRes && Array.isArray(gRes.pushes)) ? gRes.pushes : [];
          edgePhonePushCache = { data: rawList, expiresAt: nowMs + 45000 };
          if (env && env.PL_KV && ctx && typeof ctx.waitUntil === "function") {
            if(isScale)ctx.waitUntil(stmt(env.DB,"INSERT OR REPLACE INTO pl_config VALUES('feed',?)",JSON.stringify({pushes:rawList,until:nowMs+90000})).run());
            else ctx.waitUntil(kvPutJson(env, "phone_push_feed_v1", { pushes: rawList }, 90));
          }
        }
        const reqPhone = normalizeIndianPhone10Edge(params.phone || reqUrl.searchParams.get("phone") || normKey || "");
        let gpPhoneAuthed = false, gpSessionConfirmed=false;
        let since=Number(params.since||reqUrl.searchParams.get('since'))||0;
        if (reqPhone) {
          const gpSess = String(params.sessionToken || request.headers.get("X-Session-Token") || "").trim();
          const sc = await verifyStrictSessionEdge(env, reqPhone, deviceId, gpSess);
          if(sc?.ok && gpSess && deviceId){
            const lock=await getDeviceLockRecordEdge(env,reqPhone);
            const binding=sessionEntry15(lock,deviceId,gpSess);
            gpPhoneAuthed=gpSessionConfirmed=!!binding;
            since=Math.max(since,Date.parse(binding?.at)||0);
          }
        }
        const due = rawList.filter(p => {
          const published=pushTime15(p);
          const timeOk = published>since && published<=nowMs;
          if (!timeOk) return false;
          const seg = String(p.segment || "all").trim().toLowerCase();
          const hasTargets = Array.isArray(p.targetPhones) && p.targetPhones.length > 0;
          if (seg !== "all" || hasTargets) {
            if (!reqPhone || !hasTargets || !gpPhoneAuthed) return false;
            return p.targetPhones.map(tp => normalizeIndianPhone10Edge(tp)).includes(reqPhone);
          }
          return true;
        });
        const safePushes = due.slice(0, 10).map(p => ({
          publishedMs:pushTime15(p),
          id: p.id,
          title: p.title || "",
          message: p.message || "",
          imageUrl: p.imageUrl || "",
          ctaText: p.ctaText || "",
          ctaUrl: p.ctaUrl || "",
          createdAt: p.createdAt || "",
          scheduledAt: p.scheduledAt || ""
        }));
        if(gpPhoneAuthed && deviceId && gpSessionConfirmed){
          for(const item of safePushes) item.receipt=await pushReceipt(env,item.id,deviceId);
        }
        return jsonResponse({ status: "ok", pushes: safePushes });
      }

      // 5F. 0ms Broadcast Push Banner (RAM + PL_KV)
      if (action === "getbroadcastbanner") {
        const nowMs = Date.now();
        if (edgeBroadcastCache.data !== null && edgeBroadcastCache.expiresAt > nowMs) {
          const cb = edgeBroadcastCache.data;
          if (cb && cb.banner && cb.banner.targetMode && cb.banner.targetMode !== "all") {
            const reqP = normalizeIndianPhone10Edge(params.phone || params.key || "");
            if (String(cb.banner.targetMode).toLowerCase() === "single" && normalizeIndianPhone10Edge(cb.banner.targetPhone || "") !== reqP) {
              return jsonResponse({ status: "ok", banner: null });
            }
          }
          return jsonResponse(cb);
        }
        if (env && env.PL_KV) {
          const kvBc = await kvGetJson(env, "broadcast_banner_v1");
          if (kvBc && kvBc.status === "ok") {
            edgeBroadcastCache = { data: kvBc, expiresAt: nowMs + 60000 };
            return jsonResponse(kvBc);
          }
        }
        const bcRes = await gas283(gasUrl, { action: "getBroadcastBanner" }, 15000);
        if (bcRes && bcRes.status === "ok") {
          edgeBroadcastCache = { data: bcRes, expiresAt: nowMs + 60000 };
          if (env && env.PL_KV && ctx && typeof ctx.waitUntil === "function") {
            ctx.waitUntil(kvPutJson(env, "broadcast_banner_v1", bcRes, 86400));
          }
        }
        if (bcRes && bcRes.banner && bcRes.banner.targetMode && bcRes.banner.targetMode !== "all") {
          const reqPhone10 = normalizeIndianPhone10Edge(params.phone || params.key || "");
          const tm = String(bcRes.banner.targetMode || "all").toLowerCase();
          if (tm === "single" && normalizeIndianPhone10Edge(bcRes.banner.targetPhone || "") !== reqPhone10) {
            return jsonResponse({ status: "ok", banner: null });
          }
        }
        return jsonResponse(bcRes || { status: "ok", banner: null });
      }

      // 5C-2. INSTANT EDGE APP CONFIG (<50ms — Maintenance Mode, Kill-Switches, Trial Credits, Force Update)
      if (action === "getedgeappconfig") {
        const cfg = await getEdgeAppConfigV1(env);
        return jsonResponse({ status: "ok", config: {...cfg,supportPhone:commerce16(env).supportPhone} }, 200);
      }

      // 5D. ZERO-TRUST SUPER ADMIN EDGE GUARD (HMAC-SHA256 OTP TOKEN + 0ms SWR CACHE)
      if (action.startsWith("superadmin")) {
        const saPhone = getSuperAdminPhoneEdge(env);
        const headerTok = request.headers.get("X-Admin-Token") || request.headers.get("x-admin-token") || "";
        const suppliedToken = String(params.adminToken || headerTok || "").trim();
        const tokVer = await verifySignedAdminTokenEdge(edgeSecret, suppliedToken, saPhone, env);
        if (!tokVer.ok) {
          await recordAdminAuthFailureEdge(request, env);
          return jsonResponse({
            status: "denied",
            reason: "super_admin_token_required",
            detail: tokVer.reason,
            message: "Super Admin OTP verification required. Please log in with OTP again."
          }, 403);
        }
        // v10.26.00 SC-02: Optional 6-digit Admin PIN check for high-risk mutations
        const configuredAdminPin = String((env && env.SUPER_ADMIN_PIN) || "").trim();
        if (configuredAdminPin && HIGH_RISK_ADMIN_ACTIONS.has(action)) {
          const suppliedPin = String(params.adminPin || request.headers.get("X-Super-Admin-Pin") || "").trim();
          if (suppliedPin !== configuredAdminPin) {
            return jsonResponse({ status: "denied", reason: "super_admin_pin_required", message: "Super Admin Action PIN required for this operation." }, 403);
          }
        }
        // v10.26.10: Strict Server-Side Granular Permission Enforcement for Co-Admins
        if (!tokVer.isMasterOwner) {
          if (action === "superadminmanagecoadmins" || action === "superadminrevokealltokens") {
            return jsonResponse({ status: "denied", reason: "master_owner_only", message: "Only Master Owner (owner) can perform this action." }, 403);
          }
          const reqPerm = COADMIN_ACTION_PERM_MAP[action];
          if (reqPerm && !(action==="superadminsystemhealth" && tokVer.permissions?.includes("promote_ota")) && !(Array.isArray(tokVer.permissions) && tokVer.permissions.includes(reqPerm))) {
            return jsonResponse({
              status: "denied",
              reason: "permission_denied",
              requiredPermission: reqPerm,
              message: "Master Owner has not granted '" + reqPerm + "' access for your role."
            }, 403);
          }
        }
        if(action==='superadminresendwelcome'){
          if(request.method!=='POST'||!tokVer.isMasterOwner)return jsonResponse({status:'denied',message:'Owner access required.'},403);
          const phone=String(params.targetPhone||''),rid=String(params.requestId||'');
          if(!/^[6-9]\d{9}$/.test(phone)||!/^[-a-f0-9]{32,36}$/i.test(rid))return jsonResponse({status:'invalid',message:'Invalid resend request.'},400);
          if((await getBannedRegistryEdge(env)).phones.includes(phone))return jsonResponse({status:'denied',message:'Account blocked.'},403);
          const reply=await gas283(gasUrl,{action:'superadminresendwelcome',key:saPhone,adminPhone:saPhone,
            verifiedActor:tokVer.phone10,targetPhone:phone,requestId:rid},26000);
          if(reply?.status==='ok'&&typeof reply.emailSent!=='boolean')
            return jsonResponse({status:'error',message:'Update Apps Script before using Resend.'},409);
          return jsonResponse(reply||{status:'error',message:'Check Resend before trying again.'});
        }
        if(commercialActions.includes(action)){
          if(!tokVer.isMasterOwner||request.method!=='POST')return jsonResponse({status:'denied'},403);
          return await commercialAdmin(env,action,params,gasUrl,edgeSecret);
        }
        if(['superadminscale','superadminscaleupdate','superadminscalesync'].includes(action))
          return await scaleAdmin(env,params,action,tokVer.isMasterOwner,gasUrl,edgeSecret);
        if(action==='superadminprobes'){
          const results={};
          async function probe(name,test){try {results[name]=!!(await test());} catch {results[name]=false;}}
          await probe('KV write and read',async()=>{
            const k='qc:'+crypto.randomUUID();
            await env.PL_KV.put(k,k,{expirationTtl:90});
            return await env.PL_KV.get(k)===k;
          });
          if(env.DB) await probe('D1 SQL', async()=> (await env.DB.prepare('SELECT 1 AS n').first()).n===1);
          if(parseFcmServiceAccount(env))await probe('FCM OAuth',async()=>!!(await getFcmAccessTokenEdge(env))?.accessToken);
          await probe('OTP sign, wrong code and tamper rejection',async()=>{
            const k=crypto.randomUUID(), p='9000000000', code='425100';
            const {token,nonce}=await createSignedOtpTokenEdge(k,p,'',code,'qc');
            try {return (await verifySignedOtpTokenEdge(k,token,p,code)).ok &&
              (await verifySignedOtpTokenEdge(k,token,p,'425101')).reason==='invalid_otp' &&
              !(await verifySignedOtpTokenEdge(k,token+'x',p,code)).ok;} finally {edgeUsedOtpNonces.delete(nonce);}
          });
          await probe('Email and social parser',()=>{
            const html='contact@orchidworks.in <a href="https://www.instagram.com/orchidworks/">Visit</a>';
            return edgeExtractEmailsFromHtml(html).includes('contact@orchidworks.in') && edgeExtractSocialsFromHtml(html,'https://orchidworks.in').instagram;
          });
          await probe('Invalid phone and signature',async()=>!normalizeIndianPhone10Edge('xyz') && !(await verifySignedAdminTokenEdge(edgeSecret,'invalid',saPhone,env)).ok);
          return jsonResponse({status:'ok',results});
        }
        if (action === "superadminsystemhealth") {
          const ownerOps=params.ownerOps===true||String(params.ownerOps)==='1';
          if(ownerOps&&(!tokVer.isMasterOwner||request.method!=='POST'))return jsonResponse({status:'denied'},403);
          const healthReport = await buildFullSystemHealthReport(env, gasUrl, edgeSecret,ownerOps);
          return jsonResponse({ status: "ok", health: Object.assign({ rateLimiterActive: !!(env && env.PL_KV) }, healthReport) }, 200);
        }
        if (action === "superadminpromotebetatolive") {
          const promRes = await promoteBetaToLiveEdge(env, "super_admin_app", params.approvedBuild);
          if (promRes && promRes.ok) {
            await recordAdminAuditEdge(env, tokVer.phone10, tokVer.isMasterOwner ? "Master Owner" : "Co-Admin", "Push Beta to Live", "Requested v" + (promRes.promotedVersion || "latest"));
          }
          return jsonResponse(promRes, promRes.statusCode || (promRes.ok ? 200 : 400));
        }
        if (action === "superadmincheckpromotestatus") {
          const stRes = await checkPromoteStatusEdge(env,params.promotionId);
          if(stRes.conclusion==='success'||stRes.published){
            ctx.waitUntil(notifyRelease13(env).catch(()=>{}));
            const active=await (env.DB||env.PL_D1)?.prepare("SELECT v FROM pl_config WHERE k='release_active14'").first();
            const current=JSON.parse(active?.v||'{}');
            if(current.id===params.promotionId)stRes.pushStatus=await releaseStatus14(env,current.code);
          }
          return jsonResponse(stRes, stRes.ok ? 200 : 502);
        }
        // v10.26.10: Master Owner (owner) ONLY — Grant/Revoke Co-Admin Role for PocketLeads Admin APK
        if (action === "superadminmanagecoadmins") {
          if (!tokVer.isMasterOwner) {
            return jsonResponse({ status: "denied", message: "Only Master Owner (owner) can manage Admin Roles." }, 403);
          }
          const sub = String(params.subAction || params.op || "list").trim().toLowerCase();
          let list = await getCoAdminsEdge(env);
          if (sub === "add" || sub === "update" || sub === "save") {
            const p10 = normalizeIndianPhone10Edge(params.targetPhone || params.phone || "");
            const label = String(params.name || params.label || "Co-Admin").trim().slice(0, 40);
            const perms = sanitizeCoAdminPermsEdge(params.permissions);
            if (!p10 || p10.length !== 10) {
              return jsonResponse({ status: "error", message: "Valid 10-digit Indian phone number required." }, 400);
            }
            if (p10 === saPhone) {
              return jsonResponse({ status: "error", message: "Master Owner already has full Admin access." }, 400);
            }
            const nowIso = new Date().toISOString();
            const existingIdx = list.findIndex(x => normalizeIndianPhone10Edge(x.phone10) === p10);
            if (existingIdx >= 0) {
              list[existingIdx] = {
                phone10: p10,
                name: label || list[existingIdx].name || "Co-Admin",
                permissions: perms,
                addedAt: list[existingIdx].addedAt || nowIso,
                updatedAt: nowIso
              };
            } else {
              list.push({ phone10: p10, name: label, permissions: perms, addedAt: nowIso, updatedAt: nowIso });
            }
            if (env && env.PL_KV) await kvPutJson(env, "co_admins_v1", list, 365 * 86400);
            return jsonResponse({
              status: "ok",
              message: (existingIdx >= 0 ? "Updated" : "Granted") + " Admin Role for " + p10 + " (" + perms.length + " features).",
              coAdmins: list
            });
          }
          if (sub === "remove") {
            const p10 = normalizeIndianPhone10Edge(params.targetPhone || params.phone || "");
            list = list.filter(x => normalizeIndianPhone10Edge(x.phone10) !== p10);
            if (env && env.PL_KV) await kvPutJson(env, "co_admins_v1", list, 365 * 86400);
            return jsonResponse({ status: "ok", message: "Admin Role revoked for " + p10 + ".", coAdmins: list });
          }
          return jsonResponse({ status: "ok", coAdmins: list });
        }

        if (action === "superadminsetotamode") {
          const rawM = String(params.mode || "popup").trim().toLowerCase();
          const cleanM = (rawM === "silent") ? "silent" : "popup";
          if (env && env.PL_KV) {
            await env.PL_KV.put("ota_delivery_mode_v1", cleanM);
          }
          edgeOtaMetaCacheByChannel.live = { data: null, expiresAt: 0 };
          edgeOtaMetaCacheByChannel.beta = { data: null, expiresAt: 0 };
          if (env && env.PL_KV) {
            try { await env.PL_KV.delete("ota_meta_live_v1"); } catch (_) {}
            try { await env.PL_KV.delete("ota_meta_beta_v1"); } catch (_) {}
          }
          return jsonResponse({ status: "ok", mode: cleanM, message: cleanM === "silent" ? "OTA Mode set to Silent Auto Update" : "OTA Mode set to Update Popup (Update Now / Later)" }, 200);
        }

        if (action === "superadminotareport") {
          const cmpSemverOta = (a, b) => {
            const pa = String(a || "").replace(/^v/i, "").replace(/-.*$/, "").split(".").map(n => parseInt(n, 10) || 0);
            const pb = String(b || "").replace(/^v/i, "").replace(/-.*$/, "").split(".").map(n => parseInt(n, 10) || 0);
            const len = Math.max(pa.length, pb.length, 3);
            for (let i = 0; i < len; i++) {
              const da = pa[i] || 0;
              const db = pb[i] || 0;
              if (da !== db) return da > db ? 1 : -1;
            }
            return 0;
          };
          // 1. Resolve current live target release metadata
          let liveMeta = null;
          if (!liveMeta) {
            try {
              const r = await asset283(env, "ota-version.json", 0);
              if (r && r.ok) liveMeta = await r.json();
            } catch (_) {}
          }
          if (!liveMeta && env && env.PL_KV) {
            liveMeta = await kvGetJson(env, "ota_meta_live_v1");
          }
          const savedMode = (env && env.PL_KV) ? String((await env.PL_KV.get("ota_delivery_mode_v1")) || "popup").trim().toLowerCase() : "popup";
          const latestVersion = String((liveMeta && liveMeta.version) || "").trim().replace(/^v/i, "");
          const latestBuildId = String((liveMeta && liveMeta.buildId) || "").trim();

          if(!latestVersion || !env || !(env.DB || env.PL_D1))return jsonResponse({status:'error',message:'NOT TESTED — check Live version and D1.'},503);
          // 2. Load per-user OTA telemetry rows + account names from D1
          const telRows = [];
          const nameMap = {};
          let totalAccounts = 0;
          if (env && (env.DB || env.PL_D1)) {
            try {
              const [cfgRes, accRes] = await Promise.all([
                (env.DB || env.PL_D1).prepare("SELECT k, v FROM pl_config WHERE k LIKE 'ota_u:%' LIMIT 5000").all(),
                (env.DB || env.PL_D1).prepare("SELECT phone AS phone10, json_extract(profile,'$.name') AS name, 'User' AS role, enabled AS status FROM pl_accounts LIMIT 5000").all()
              ]);
              const accs = (accRes && accRes.results) || [];
              totalAccounts = accs.length;
              for (const a of accs) {
                const p = normalizeIndianPhone10Edge(a.phone10 || "");
                if (p) nameMap[p] = { name: String(a.name || "").trim(), role: String(a.role || ""), status: String(a.status || "") };
              }
              for (const r of ((cfgRes && cfgRes.results) || [])) {
                try {
                  const obj = JSON.parse(r.v || "{}");
                  if (obj && obj.phone10) telRows.push(obj);
                } catch (_) {}
              }
            } catch (_) {return jsonResponse({status:'error',message:'NOT TESTED — could not read D1 OTA records.'},503);}
          }

          let onLatestCount = 0;
          let outdatedCount = 0;
          let receivedCount = 0;
          let popupSeenCount = 0;
          let popupDismissedCount = 0;
          let updatedPopupCount = 0;
          let updatedSilentCount = 0;
          let failedCount = 0;

          const reported=new Set();
          const users = telRows.filter(u=>{
            const phone=normalizeIndianPhone10Edge(u.phone10);
            if(!phone||reported.has(phone)||(totalAccounts&&!nameMap[phone]))return false;
            reported.add(phone);
            return true;
          }).map(u => {
            const p10 = normalizeIndianPhone10Edge(u.phone10 || "");
            const acc = nameMap[p10] || {};
            const effVer = String(u.otaVersion || u.apkVersion || "").trim().replace(/^v/i, "");
            const effClean = effVer.replace(/-.*$/, "");
            const liveBid="live|"+latestVersion+"|"+latestBuildId;
            const isLatest = Number(liveMeta.versionCode)>0 && Number(u.apkCode)>0
              ? Number(u.apkCode)===Number(liveMeta.versionCode) && u.apkVersion===latestVersion
              : cmpSemverOta(u.apkVersion||"",latestVersion)===0;
            const sawLatestPopup=!!u.popupSeenAt && u.popupSeenVersion===latestVersion &&
              (!u.popupSeenBuildId||u.popupSeenBuildId===liveBid||u.popupSeenBuildId===latestBuildId);
            const dismissedLatest=!!u.dismissedAt&&u.dismissedVersion===latestVersion&&!isLatest;
            const updatedLatest=!!u.updatedAt&&isLatest&&u.updatedVersion===latestVersion;
            const receivedLatest=u.receivedBuildId===liveBid||sawLatestPopup||updatedLatest;
            if(receivedLatest)receivedCount++;
            const updatedMode = updatedLatest ? (u.updatedMode === "silent" ? "silent" : "popup") : "";
            const hasActiveFailure = !!(u.failedVersion===latestVersion && u.failedAt && (!u.updatedAt || u.failedAt > u.updatedAt) && !isLatest);

            if (isLatest) onLatestCount++; else outdatedCount++;
            if (sawLatestPopup) popupSeenCount++;
            if (dismissedLatest) popupDismissedCount++;
            if (updatedLatest && updatedMode === "popup") updatedPopupCount++;
            if (updatedLatest && updatedMode === "silent") updatedSilentCount++;
            if (hasActiveFailure) failedCount++;

            return {
              phone10: p10,
              name: acc.name || "",
              role: acc.role || "",
              deviceModel: String(u.deviceModel || "Android Device"),
              apkVersion: String(u.apkVersion || ""),
              currentVersion: effVer || String(u.apkVersion || "?"),
              isLatest, receivedLatest,
              lastEvent: String(u.lastEvent || "heartbeat"),
              sawLatestPopup,
              popupSeenAt: Number(u.popupSeenAt || 0),
              dismissedLatest,
              updatedLatest,
              updatedMode,
              updatedAt: Number(u.updatedAt || 0),
              hasActiveFailure,
              lastError: hasActiveFailure ? String(u.lastError || "") : "",
              lastSeenAt: Number(u.lastSeenAt || 0)
            };
          }).sort((a, b) => (b.lastSeenAt || 0) - (a.lastSeenAt || 0));
          const totalTracked=users.length;
          for(const [phone10,account] of Object.entries(nameMap)){
            if(!reported.has(phone10))users.push({phone10,name:account.name,role:account.role,pending:true,lastSeenAt:0});
          }

          return jsonResponse({
            status: "ok",
            latest: {
              pushStatus: await releaseStatus14(env,liveMeta.versionCode),
              version: latestVersion || "Unknown",
              buildId: latestBuildId || "",
              updateMode: savedMode === "silent" ? "silent" : "popup"
            },
            summary: {
              receivedCount, totalTracked, pendingCount:users.length-totalTracked,
              totalAccounts,
              onLatestCount,
              outdatedCount,
              popupSeenCount,
              popupDismissedCount,
              updatedPopupCount,
              updatedSilentCount,
              updatedTotalCount: updatedPopupCount + updatedSilentCount,
              failedCount
            },
            users
          }, 200);
        }
        const actorLabel = tokVer.isMasterOwner ? "Master Owner" : "Co-Admin";
        if (action === "superadminmanageedgeconfig") {
          const sub = String(params.subAction || "get").trim().toLowerCase();
          if (sub === "save") {
            const cur = await getEdgeAppConfigV1(env);
            const incoming = (params.config && typeof params.config === "object") ? params.config : params;
            const updated = {
              maintenanceMode: incoming.maintenanceMode !== undefined ? !!incoming.maintenanceMode : cur.maintenanceMode,
              maintenanceMessage: String(incoming.maintenanceMessage || cur.maintenanceMessage).slice(0, 240),
              killSwitches: Object.assign({}, cur.killSwitches, incoming.killSwitches || {}),
              appSettings: Object.assign({}, cur.appSettings, incoming.appSettings || {}),
              alertSettings: Object.assign({}, cur.alertSettings, incoming.alertSettings || {})
            };
            if (env && env.PL_KV) await kvPutJson(env, "edge_app_config_v1", updated, 365 * 86400);
            edgeAppConfigCache = { data: updated, expiresAt: Date.now() + 30000 };
            await recordAdminAuditEdge(env, tokVer.phone10, actorLabel, "Update Edge Config", "Maintenance=" + updated.maintenanceMode + ", Trial=" + updated.appSettings.freeTrialCredits);
            return jsonResponse({ status: "ok", config: updated, message: "Remote Edge Config saved & active instantly!" }, 200);
          }
          const cfg = await getEdgeAppConfigV1(env);
          return jsonResponse({ status: "ok", config: cfg }, 200);
        }

        if (action === "superadmingetauditlog") {
          const logs = (env && env.PL_KV) ? ((await kvGetJson(env, "sa_audit_log_v1")) || []) : [];
          return jsonResponse({ status: "ok", logs: Array.isArray(logs) ? logs : [] }, 200);
        }

        if (action === "superadmingetalerts") {
          const alerts = (env && env.PL_KV) ? ((await kvGetJson(env, "sa_alerts_v1")) || []) : [];
          const cfg = await getEdgeAppConfigV1(env);
          return jsonResponse({ status: "ok", alerts: Array.isArray(alerts) ? alerts : [], alertSettings: cfg.alertSettings }, 200);
        }

        if (action === "superadminresetdevicelock") {
          const p10 = normalizeIndianPhone10Edge(params.targetPhone || params.phone || "");
          if (!p10) return jsonResponse({ status: "error", message: "Valid 10-digit phone required." }, 400);
          const rec = await getDeviceLockRecordEdge(env, p10);
          rec.mobile = [];
          rec.pc = [];
          rec.switchCount = 0;
          edgeDevLockCache.set(p10, { data: rec, expiresAt: Date.now() + 15000 });
          if(isScale)await scaleLockWrite(env,p10,rec); else if (env && env.PL_KV) await kvPutJson(env, "dev_lock_" + p10, rec, 180 * 86400);
          clearUserEdgeCaches(p10);
          await recordAdminAuditEdge(env, tokVer.phone10, actorLabel, "Reset Device Lock", "Phone: " + p10);
          return jsonResponse({ status: "ok", message: "Device lock reset & active sessions logged out for " + p10 + "." }, 200);
        }

        if (action === "superadminsetdeviceslots") {
          const p10 = normalizeIndianPhone10Edge(params.targetPhone || params.phone || "");
          if (!p10) return jsonResponse({ status: "error", message: "Valid 10-digit phone required." }, 400);
          const mode = String(params.deviceMode || "1m_1pc").trim().toLowerCase();
          const rec = await getDeviceLockRecordEdge(env, p10);
          rec.mode = mode;
          if (mode === "1_strict") { rec.maxMobile = 1; rec.maxPc = 1; }
          else if (mode === "2m_2pc") { rec.maxMobile = 2; rec.maxPc = 2; }
          else { rec.maxMobile = 1; rec.maxPc = 1; }
          edgeDevLockCache.set(p10, { data: rec, expiresAt: Date.now() + 15000 });
          if(isScale)await scaleLockWrite(env,p10,rec); else if (env && env.PL_KV) await kvPutJson(env, "dev_lock_" + p10, rec, 180 * 86400);
          await recordAdminAuditEdge(env, tokVer.phone10, actorLabel, "Set Device Slots", p10 + " -> " + mode);
          return jsonResponse({ status: "ok", message: "Device limit updated (" + mode + ") for " + p10 + "." }, 200);
        }

        if (action === "superadminbandevice") {
          const p10 = normalizeIndianPhone10Edge(params.targetPhone || params.phone || "");
          const unban = params.unban === true || String(params.unban || "") === "1";
          if (!p10) return jsonResponse({ status: "error", message: "Valid 10-digit phone required." }, 400);
          if (p10 === saPhone) return jsonResponse({ status: "error", message: "Master Owner cannot be banned." }, 400);
          if(!env.PL_KV)return jsonResponse({status:'error',message:'PL_KV unavailable'},503);
          const reg=JSON.parse(JSON.stringify(await getBannedRegistryEdge(env)));
          reg.links=reg.links||{};
          const affectedDevices=await updateBanLinks(env,reg,p10,unban);
          const saved = await gas283(gasUrl,{action:'superAdminUpdateUser',targetPhone:p10,adminToken:suppliedToken,adminPhone:saPhone,key:saPhone,edgeSecret,banTransition:true,status:unban?'Active':'Banned'},20000);
          if(saved?.status!=='ok') return jsonResponse({status:'error',message:saved?.message||'Sheet status failed'},502);
          invalidateDashCaches(env,ctx,p10);
          clearUserEdgeCaches(p10);
          try { await env.PL_KV.put('banned_devices_v1',JSON.stringify(reg)); }
          catch {return jsonResponse({status:'error',message:'Sheet updated, device sync incomplete. Retry this action.'},503);}
          edgeBannedCache = { data: reg, expiresAt: Date.now() + 20000 };

          clearUserEdgeCaches(p10);
          await recordAdminAuditEdge(env, tokVer.phone10, actorLabel, unban ? "Unban User/Device" : "Ban User/Device", "Phone: " + p10 + " (" + affectedDevices.length + " devices)");
          return jsonResponse({ status: "ok", message: (unban ? "Unbanned " : "Banned phone & devices for ") + p10 + "." }, 200);
        }

        if(action==='superadminupdateuser'&&params.renewPlan){
          const phone=normalizeIndianPhone10Edge(params.targetPhone);
          if(!phone||params.targetId||!tokVer.isMasterOwner)return jsonResponse({status:'denied',message:'Owner renewal only.'},403);
          if((await getBannedRegistryEdge(env)).phones.includes(phone))return jsonResponse({status:'denied',message:'Unban this account before renewal.'},403);
          params.renewScale=!!isScale;
        }
        if(isScale&&(action==='superadmindeleteuser'||(action==='superadminupdateuser'&&
            ((params.availableCredit!=null&&params.availableCredit!=='')||Number(params.creditDelta??params.addCredits)<0)))){
          const target=normalizeLicenceKey(params.targetId||params.targetPhone||params.phone||'');
          const busy=await stmt(env.DB,`SELECT k FROM pl_accounts a WHERE (k=? OR phone=?) AND
          (dirty=1 OR EXISTS(SELECT 1 FROM pl_events e WHERE e.k=a.k AND settled IS NULL AND until_ms>?)) LIMIT 1`,
            target,normalizeIndianPhone10Edge(target),Date.now()).first();
          if(busy)return jsonResponse({status:'retry',message:'Pause extraction and sync pending credits before editing this balance or deleting the account.'},409);
        }
        if (action === "superadmindeleteuser") {
          const p10 = normalizeIndianPhone10Edge(params.targetPhone || params.phone || "");
          if (!p10) return jsonResponse({ status: "error", message: "Valid 10-digit phone required." }, 400);
          if (p10 === saPhone) return jsonResponse({ status: "error", message: "Master Owner account cannot be deleted." }, 400);
          params.adminToken = suppliedToken;
          params.adminPhone = saPhone;
          params.key = saPhone;
          params.edgeSecret = edgeSecret;
          params.targetPhone = p10;
          // Try GAS delete; if GAS doesn't have delete handler yet, fall back to marking Deleted/Inactive + 0 credits
          let delRes = await gas283(gasUrl, params, 25000);
          if (!delRes || delRes.status !== "ok") {
            delRes = await gas283(gasUrl, {
              action: "superAdminUpdateUser",
              adminToken: suppliedToken,
              adminPhone: saPhone,
              key: saPhone,
              edgeSecret: edgeSecret,
              targetPhone: p10,
              status: "Deleted",
              availableCredit: 0
            }, 25000);
          }
          if(delRes?.status!=="ok")return jsonResponse({status:"error",message:"Delete failed"},502);
          clearUserEdgeCaches(p10);
          edgePhoneDirectory.delete(p10);
          edgeDevLockCache.delete(p10);
          if(isScale){
            await stmt(env.DB,'UPDATE pl_accounts SET enabled=0 WHERE phone=?',p10).run();
            await stmt(env.DB,'DELETE FROM pl_devices WHERE k=?',p10).run();
          }
          if (env && env.PL_KV) {
            try { await env.PL_KV.delete("dev_lock_" + p10); } catch (_) {}
          }
          invalidateDashCaches(env, ctx, "");
          await recordAdminAuditEdge(env, tokVer.phone10, actorLabel, "Delete User", "Phone: " + p10);
          return jsonResponse({ status: "ok", message: "User " + p10 + " deleted & cleared from all caches." }, 200);
        }

        if (action === "superadminbulkbonus") {
          const bonus = Math.max(1, Math.min(50000, Number(params.bonusCredits || 0)));
          const phones = Array.isArray(params.targetPhones) ? params.targetPhones.map(normalizeIndianPhone10Edge).filter(Boolean).slice(0, 50) : [];
          if (!bonus || !phones.length) {
            return jsonResponse({ status: "error", message: "Bonus credits & at least 1 target user required." }, 400);
          }
          let okCount = 0;
          for (const p10 of phones) {
            try {
              const uRes = await gas283(gasUrl, {
                action: "superAdminUpdateUser",
                adminToken: suppliedToken,
                adminPhone: saPhone,
                key: saPhone,
                edgeSecret: edgeSecret,
                targetPhone: p10,
                creditDelta: bonus
              }, 12000);
              if (uRes && uRes.status === "ok") { okCount++; clearUserEdgeCaches(p10); }
            } catch (_) {}
          }
          invalidateDashCaches(env, ctx, "");
          await recordAdminAuditEdge(env, tokVer.phone10, actorLabel, "Bulk Bonus Credits", "+" + bonus + " credits to " + okCount + "/" + phones.length + " users");
          return jsonResponse({ status: "ok", updated: okCount, total: phones.length, message: "Added +" + bonus + " credits to " + okCount + " users!" }, 200);
        }

        if (action === "superadminrevokealltokens") {
          const revokeTs = Date.now();
          if (env && env.PL_KV) {
            await env.PL_KV.put("sa_revoked_before", String(revokeTs));
          }
          return jsonResponse({ status: "ok", revokedBefore: revokeTs, message: "All prior Super Admin tokens have been revoked. Re-login with OTP." }, 200);
        }
        // Forward verified adminToken & server-verified phone to GAS
        params.adminToken = suppliedToken;
        params.adminPhone = saPhone;
        params.key = saPhone;
        params.edgeSecret = edgeSecret;
        params.verifiedActor=tokVer.phone10;
        delete params.banTransition;
        if(action==='superadmincreateuser' && !tokVer.isMasterOwner && Number(params.partnerSlots??params.initialSlots)>0 && !tokVer.permissions.includes('partners'))return jsonResponse({status:'denied',message:'Slot grant permission required'},403);
        if(action==='superadmincreateuser' && params.assignedPartnerPhone && (await getBannedRegistryEdge(env)).phones.includes(normalizeIndianPhone10Edge(params.assignedPartnerPhone))) return jsonResponse({status:'invalid',message:'Parent is banned'},400);
        if ((action === "superadminsendnotification" || action === "superadminsendphonepush" || action === "superadminpublishbroadcast") && params.imageData && String(params.imageData).startsWith("data:image/")) {
          const imgId = "img_" + Date.now() + "_" + Math.random().toString(36).slice(2, 7);
          const dataUri = String(params.imageData);
          edgeNotifImgCache.set(imgId, dataUri);
          if (edgeNotifImgCache.size > 40) {
            const oldestImg = edgeNotifImgCache.keys().next().value;
            if (oldestImg) edgeNotifImgCache.delete(oldestImg);
          }
          if (env && env.PL_KV) {
            await kvPutJson(env, "notif_img_" + imgId, { dataUri }, 30 * 86400);
            params.imageUrl = reqUrl.origin + "/exec?action=getnotifimage&id=" + imgId;
          } else {
            params.imageUrl = dataUri.slice(0, 44000);
          }
          delete params.imageData;
        }

        const saRes = await gas283(gasUrl, params, 28000);
        if(action==='superadminupdateuser'&&params.renewPlan&&saRes?.status==='ok'){
          if(!saRes.renewed)return jsonResponse({status:'error',message:'Update Apps Script to v10.28.9 before renewal.'},409);
          if(isScale&&saRes.synced){
            const updated=await env.DB.prepare('SELECT enabled FROM pl_accounts WHERE phone=?').bind(normalizeIndianPhone10Edge(params.targetPhone)).first();
            if(!updated?.enabled){saRes.synced=false;saRes.message='Saved in Sheet. Wallet sync pending. Do not add credits again.';}
          }
        }
        if(action==='superadminlistphonepushes' && Array.isArray(saRes?.pushes) && env.PL_KV){
          if(isScale){
            const stats=await batchPushCounts(env,saRes.pushes).catch(()=>null);
            for(const p of saRes.pushes)p.analytics=p.analyticsVersion===1?stats?.get(p.id)??null:null;
          }else for (const p of saRes.pushes) p.analytics=p.analyticsVersion===1 ? await pushCounts(env,p.id).catch(()=>null) : null;
        }
        if(action==='superadmindashboard' && saRes?.status==='ok'){
          if(!tokVer.isMasterOwner){
            const can=k=>tokVer.permissions.includes(k);
            if(!can('orders'))saRes.pendingOrders=[];
            if(!can('users')&&!can('reports')){
              saRes.users=(can('partners')||can('create'))?saRes.users.filter(u=>u.isPartner).map(u=>({phone10:u.phone10,name:u.name,isPartner:true,status:u.status})):[];
            }
            if(!can('partners')&&!can('create')&&!can('users')&&!can('reports'))saRes.partners=[];
          }
          if(isScale && tokVer.isMasterOwner && Array.isArray(saRes.users)){
            const docs=await env.DB.prepare('SELECT phone,balance,unlimited FROM pl_accounts').all();
            const byPhone=new Map(docs.results.map(x=>[x.phone,x]));
            for(const u of saRes.users){const a=byPhone.get(u.phone10);if(a)u.availableCredit=a.unlimited?'unlimited':a.balance;}
            ctx.waitUntil(scalePartners(env,saRes.users));
          }
          const bans=await getBannedRegistryEdge(env);
          for(const user of saRes.users) if(bans.phones.includes(user.phone10)) user.status='banned';
        }
        if (action === "superadmindashboard" && saRes && saRes.status === "ok") {
          try {
            const h = buildEdgeHealthStatus(env);
            if (h.warnings && h.warnings.length) saRes._edgeWarnings = h.warnings;
          } catch (_) {}
          const t = Date.now();
          edgeSaDashCache.data = saRes;
          edgeSaDashCache.fetchedAt = t;
          edgeSaDashCache.expiresAt = t + 3600000;
          if (env && env.PL_KV && ctx && typeof ctx.waitUntil === "function") {
            ctx.waitUntil(kvPutJson(env, "sa_dash_v1", { data: saRes, fetchedAt: t, expiresAt: t + 3600000 }, 3600));
          }
          saRes._callerIsMasterOwner = !!tokVer.isMasterOwner;
          saRes._callerPermissions = tokVer.permissions || [];
        }
        if (action !== "superadmindashboard" && action !== "superadminimpersonate" && action !== "superadminsystemhealth" && saRes && saRes.status === "ok") {
          const targetPartner = normalizeIndianPhone10Edge(params.assignedPartnerPhone || params.partnerPhone || params.targetPhone || params.phone || params.userPhone || "");
          const targetKeyOrPhone = params.targetKey || params.userKey || params.targetPhone || params.userPhone || params.phone || targetPartner || "";
          clearUserEdgeCaches(targetKeyOrPhone);
          if (targetPartner) clearUserEdgeCaches(targetPartner);
          edgePartnerDashCache.clear();
          invalidateDashCaches(env, ctx, targetPartner);
          const syncPhones = [targetPartner, normalizeIndianPhone10Edge(targetKeyOrPhone)].filter(Boolean);
          if (syncPhones.length && ctx && typeof ctx.waitUntil === "function") {
            ctx.waitUntil(dispatchSilentSyncPushEdge(env, syncPhones, action));
          }
        }
        if ((action === "superadminimpersonate" || action === "superadminreturnself") && saRes && saRes.status === "ok" && saRes.key) {
          const impK = normalizeLicenceKey(saRes.key);
          edgeSessions.delete(impK + "|" + deviceId);
          edgeBootstrapCache.delete(impK + "|" + deviceId);
        }
        if (action === "superadmincreateuser" && saRes && saRes.status === "ok" && saRes.user && saRes.user.phone10) {
          edgePhoneDirectory.set(saRes.user.phone10, {
            key: saRes.user.phone10,
            phone10: saRes.user.phone10,
            active: true,
            licenceStatus: "active",
            validityActive: true,
            validityExpired: false,
            expiryDate: "",
            userName: saRes.user.name || "",
            supportEmail: ""
          });
          persistPhoneDirectoryToKv(env, ctx);
        }
        if ((action === "superadminsendphonepush" || action === "superadminmanagephonepush") && saRes && saRes.status === "ok") {
          if(env.DB){
            try{
              await env.DB.prepare("DELETE FROM pl_config WHERE k='feed'").run();
              saRes.scheduleIndexed=await rememberSchedule(env.DB,saRes.scheduleIndex,Date.now());
            }catch(_){saRes.scheduleIndexed=false;}
          }
          delete saRes.scheduleIndex;
          edgePhonePushCache = { data: null, expiresAt: 0 };
          if (env && env.PL_KV && ctx && typeof ctx.waitUntil === "function") {
            ctx.waitUntil(kvDelete(env, "phone_push_feed_v1"));
            if (action === "superadminsendphonepush" && saRes.push && !saRes.push.scheduledAt) {
              saRes.fcmConfigured = !!parseFcmServiceAccount(env);
              if (saRes.fcmConfigured) {
                try {
                  const fcmPromise = dispatchFcmPushEdge(env, saRes.push);
                  const fcmStats = await Promise.race([
                    fcmPromise,
                    new Promise(r => setTimeout(() => r({ pending: true }), 3500))
                  ]);
                  if (fcmStats && fcmStats.pending) {
                    ctx.waitUntil(fcmPromise);
                    saRes.fcmStatus = "dispatching";
                  } else if (fcmStats) {
                    saRes.fcmSent = fcmStats.sent || 0;
                    saRes.fcmDevices = fcmStats.devices || 0;
                    saRes.fcmStatus = fcmStats.error ? "error" : fcmStats.failed ? "partial" : "complete";
                  }
                } catch (_) {}
              }
            }
          }
        }
        if ((action === "superadminsendnotification" || action === "superadminmanagenotification") && saRes && saRes.status === "ok") {
          cachedNotifications = { data: null, expiresAt: 0 };
        }
        if (action === "superadminreplyticket" && saRes && saRes.status === "ok") {
          edgeTicketsCache.clear();
          cachedNotifications = { data: null, expiresAt: 0 };
          const uPhone = normalizeIndianPhone10Edge(saRes.userPhone || params.userPhone || "");
          if (uPhone && env && env.PL_KV && ctx && typeof ctx.waitUntil === "function") {
            const tSubj = String(saRes.subject || saRes.ticketId || "Support Ticket").trim();
            const tStat = String(saRes.statusText || params.status || "Updated").trim();
            const tRep = String(saRes.replyText || params.reply || "").trim();
            ctx.waitUntil(dispatchFcmPushEdge(env, {
              id: "tkt_" + Date.now(),
              title: "🎫 Ticket " + tStat + ": " + tSubj.slice(0, 60),
              message: tRep ? ("Support Reply: " + tRep.slice(0, 240)) : ("Your support ticket status changed to " + tStat + "."),
              segment: "targeted",
              targetPhones: [uPhone],
              ctaText: "Open Tickets"
            }));
          }
        }
        if ((action === "superadminpublishbroadcast" || action === "superadminclearbroadcast" || action === "superadmintogglebroadcast") && saRes && saRes.status === "ok") {
          const bcObj = { status: "ok", banner: saRes.banner || null };
          edgeBroadcastCache = { data: bcObj, expiresAt: Date.now() + 60000 };
          if (env && env.PL_KV && ctx && typeof ctx.waitUntil === "function") {
            ctx.waitUntil(kvPutJson(env, "broadcast_banner_v1", bcObj, 86400));
          }
        }
        return jsonResponse(saRes);
      }

      // 5E. FAST PARTNER DASHBOARD SWR EDGE CACHE (RAM + KV)
      if (action === "partnerdashboard") {
        if(params.force==='1')edgePartnerDashCache.delete(normKey);
        const pPhone = normalizeIndianPhone10Edge(normKey || params.phone || "");
        const forceRefresh = action==="superadmindashboard" || String(params.force || params.fresh || "") === "1" || params.force === true;
        const nowMs = Date.now();
        if (pPhone && !forceRefresh) {
          let cached = edgePartnerDashCache.get(pPhone);
          if ((!cached || cached.expiresAt <= nowMs) && env && env.PL_KV) {
            const kvP = await kvGetJson(env, "partner_dash_" + pPhone);
            if (kvP && kvP.data && kvP.expiresAt > nowMs) {
              edgePartnerDashCache.set(pPhone, kvP);
              cached = kvP;
            }
          }
          if (cached && cached.data && cached.expiresAt > nowMs) {
            if (nowMs - cached.fetchedAt > 60000 && ctx && typeof ctx.waitUntil === "function") {
              ctx.waitUntil((async () => {
                try {
                  const fresh = await gas283(gasUrl, params, 25000);
                  if (fresh && fresh.status === "ok") {
                    const t = Date.now();
                    const entry = { data: fresh, fetchedAt: t, expiresAt: t + 1800000 };
                    edgePartnerDashCache.set(pPhone, entry);
                    await kvPutJson(env, "partner_dash_" + pPhone, entry, 1800);
                  }
                } catch (_) {}
              })());
            }
            return jsonResponse(Object.assign({}, cached.data, { cachedEdge: true }));
          }
        }
        const pRes = await gas283(gasUrl, params, 25000);
        if (pPhone && pRes && pRes.status === "ok") {
          const t = Date.now();
          const entry = { data: pRes, fetchedAt: t, expiresAt: t + 1800000 };
          edgePartnerDashCache.set(pPhone, entry);
          if (env && env.PL_KV && ctx && typeof ctx.waitUntil === "function") {
            ctx.waitUntil(kvPutJson(env, "partner_dash_" + pPhone, entry, 1800));
          }
        }
        return jsonResponse(pRes);
      }

      // 5C. Partner Model & Website Customer Creation (instant Edge phone injection + cache invalidation)
      if (action === "partnercreatecustomer" || action === "partnerrenewcustomer" || action === "websitecreatecustomer" || action === "partnerbuyslots" || action === "partnerverifypayment") {
        if (action === "partnercreatecustomer" && /trial/i.test(String(params.plan || params.validity || ""))) {
          return jsonResponse({ status: "denied", reason: "super_admin_only", message: "Free Trial is only available via Super Admin or Website." }, 403);
        }
        const createRes = await gas283(gasUrl, params, 28000);
        if (createRes && createRes.status === "ok") {
          const pPhone = normalizeIndianPhone10Edge(normKey || params.phone || "");
          const custPhone = normalizeIndianPhone10Edge((createRes.customer && createRes.customer.phone10) || params.customerPhone || params.targetPhone || "");
          if (pPhone && action==="partnercreatecustomer" && createRes.partnerSlots && env.DB) {
            const {totalSlots,slotsSold}=createRes.partnerSlots;
            ctx.waitUntil(stmt(env.DB,"UPDATE pl_partners SET slots=max(slots,?),sold=max(sold,?) WHERE phone=?",totalSlots,slotsSold,pPhone).run().catch(()=>{}));
          }
          if (pPhone) clearUserEdgeCaches(pPhone);
          if (custPhone) clearUserEdgeCaches(custPhone);
          invalidateDashCaches(env, ctx, pPhone);
          const syncList = [custPhone, pPhone].filter(Boolean);
          if (syncList.length && ctx && typeof ctx.waitUntil === "function") {
            ctx.waitUntil(dispatchSilentSyncPushEdge(env, syncList, action));
          }
        }
        if ((action === "partnercreatecustomer" || action === "websitecreatecustomer") && createRes && createRes.status === "ok" && createRes.customer && createRes.customer.phone10 && createRes.customer.licenceKey) {
          const c = createRes.customer;
          edgePhoneDirectory.set(c.phone10, {
            key: c.licenceKey,
            phone10: c.phone10,
            active: true,
            licenceStatus: "active",
            validityActive: true,
            validityExpired: false,
            expiryDate: "",
            userName: c.name || c.customerName || "",
            supportEmail: ""
          });
          persistPhoneDirectoryToKv(env, ctx);
        }
        return jsonResponse(createRes);
      }


      // 5L. Instant Edge RAM Cache for User Support Tickets (0 KV writes!)
      if (action === "getsupporttickets" && normKey) {
        const nowMs = Date.now();
        const cachedT = edgeTicketsCache.get(normKey);
        if (cachedT && cachedT.expiresAt > nowMs) {
          return jsonResponse(Object.assign({}, cachedT.data, { cachedEdge: true }));
        }
        const tRes = await gas283(gasUrl, params, 22000);
        if (tRes && tRes.status === "ok") {
          edgeTicketsCache.set(normKey, { data: tRes, expiresAt: nowMs + 60000 });
        }
        return jsonResponse(tRes);
      }

      // 5M. Google Sheet onEdit Ticket Notification Webhook (Edge Secret verified)
      if (action === "notifyticketupdate") {
        if (!edgeSecret || String(params.edgeSecret || "") !== edgeSecret) {
          return jsonResponse({ status: "denied", reason: "invalid_edge_secret" }, 403);
        }
        edgeTicketsCache.clear();
        cachedNotifications = { data: null, expiresAt: 0 };
        const tPhone = normalizeIndianPhone10Edge(params.userPhone || params.phone || "");
        const tSubj = String(params.subject || params.ticketId || "Support Ticket").trim();
        const tStat = String(params.status || "Updated").trim();
        const tRep = String(params.reply || "").trim();
        if (tPhone && env && env.PL_KV && ctx && typeof ctx.waitUntil === "function") {
          ctx.waitUntil(dispatchFcmPushEdge(env, {
            id: "tkt_" + Date.now(),
            title: "🎫 Ticket " + tStat + ": " + tSubj.slice(0, 60),
            message: tRep ? ("Reply: " + tRep.slice(0, 240)) : ("Your support ticket status is now " + tStat + "."),
            segment: "targeted",
            targetPhones: [tPhone],
            ctaText: "View Ticket"
          }));
        }
        return jsonResponse({ status: "ok", notified: !!tPhone });
      }

      if (action === "submitticket") {
        const tktEdge = String(request.headers.get("X-Edge-Secret") || params.edgeSecret || "").trim();
        if (!(edgeSecret && timingSafeEqualEdge(tktEdge, edgeSecret))) {
          const tktSess = String(params.sessionToken || request.headers.get("X-Session-Token") || "").trim();
          const tktTarget = normalizeIndianPhone10Edge(params.phone || normKey || "");
          if(!tktTarget||!tktSess)return jsonResponse({status:"unauthorized"},401); {
            const sc = await verifyStrictSessionEdge(env, tktTarget, deviceId, tktSess);
            if (!sc.ok) return jsonResponse({ status: "unauthorized", message: sc.message || "Valid session required to submit ticket." }, 401);
          }
        }
        if (normKey) edgeTicketsCache.delete(normKey);
      }

      // 6. All other actions (or initial uncached accountBootstrap / activate / release / submitTicket)
      if (action === "activate" || action === "release") {
        edgeSessions.delete(normKey + "|" + deviceId);
        edgeBootstrapCache.delete(normKey + "|" + deviceId);
      }
      if(!gateway&&!protected283.includes(action)&&!['reportapiusage','reportleadmetrics','logapierror','getbroadcastbanner'].includes(action))return jsonResponse({status:'denied'},403);
      if(!gateway&&!protected283.includes(action)&&action!=='getbroadcastbanner'&&!(await scaleGuard(env,normKey,deviceId,sessToken)))return jsonResponse({status:'denied'},403);
      params.action=action;
      const gasRes = await gas283(gasUrl, params, 25000);
      if (gasRes && normKey) {
        const rawAvail = (gasRes.account && gasRes.account.availableCredit !== undefined)
          ? gasRes.account.availableCredit
          : (gasRes.availableCredit !== undefined ? gasRes.availableCredit : gasRes.structuredCredit);
        if (String(rawAvail || "").toLowerCase() === "unlimited") {
          edgeLiveCredits.delete(normKey);
          if (deviceId && edgeSessions.has(normKey + "|" + deviceId)) {
            const cs = edgeSessions.get(normKey + "|" + deviceId);
            if (cs && cs.sess) {
              cs.sess.unlimited = true;
              cs.sess.availableCredit = "unlimited";
              if (cs.sess.snapshot) cs.sess.snapshot.availableCredit = "unlimited";
            }
          }
        } else if (rawAvail !== null && rawAvail !== undefined && rawAvail !== "" && Number.isFinite(Number(rawAvail))) {
          const numAvail = Math.max(0, Number(rawAvail));
          edgeLiveCredits.set(normKey, numAvail);
          if (deviceId && edgeSessions.has(normKey + "|" + deviceId)) {
            const cs = edgeSessions.get(normKey + "|" + deviceId);
            if (cs && cs.sess) {
              cs.sess.unlimited = false;
              cs.sess.availableCredit = numAvail;
              if (cs.sess.snapshot) {
                cs.sess.snapshot.availableCredit = numAvail;
                cs.sess.snapshot.structuredCredit = numAvail;
                cs.sess.snapshot.googleMapsCredit = numAvail;
              }
            }
          }
        }
      }
      if (gasRes && gasRes.status === "ok" && (action === "accountbootstrap" || action === "getlicencestatus" || action === "check") && normKey && deviceId) {
        edgeBootstrapCache.set(normKey + "|" + deviceId, {
          data: gasRes,
          syncedAt: Date.now(),
          expiresAt: Date.now() + 25000
        });
      }
      if(isScale&&normKey&&gasRes?.status==='ok'&&['accountbootstrap','check','activate'].includes(action))setWallet(gasRes,await wallet(env,normKey));
      return jsonResponse(gasRes);
    } catch (err) {
      return jsonResponse({
        status: "error",
        message: String((err && err.message) || err || "Edge proxy error")
      }, 500);
    }
  },

  // v10.25.01 (#6): Optional 1-min Free Cloudflare Cron Trigger for Scheduled FCM Pushes
  async scheduled(event, env, ctx) {
    try {
      const gasUrl = (env && env.GAS_BACKEND_URL) || DEFAULT_GAS_BACKEND_URL;
      const edgeSecret = getConfiguredEdgeSecret(env);
      env=await commercialEnv(env);
      const nowMs = Date.now();
      const nowUtc = new Date(nowMs);
      const utcMin = nowUtc.getUTCMinutes();
      const isScaleActive = scaleOn(env);
      if(env.DB&&(env.commercial.raw||isScaleActive)){
        if(event.cron==='* * * * *')await stmt(env.DB,"INSERT OR REPLACE INTO pl_config(k,v) VALUES('cron_seen',?)",String(nowMs)).run();
        if(isScaleActive&&!env.commercial.state.paused)await ensureCommercialSchema(env.DB);
      }
      if(env.commercial.state.until>nowMs)return;
      const cachedPolicy = isScaleActive ? await scalePolicy(env) : null;
      if(isScaleActive&&utcMin%10===7){
        try{
          await env.DB.prepare("DELETE FROM pl_api_cache WHERE id IN (SELECT id FROM pl_api_cache WHERE expires<=? ORDER BY expires LIMIT 500)").bind(nowMs).run();
          const paid=cachedPolicy.plan==='paid';
          const use=cachedPolicy.totals||{};
          const loops=paid?4:(use.observed_writes||0)>=80000?0:1;
          await stmt(env.DB,"DELETE FROM pl_config WHERE k LIKE 'guard:%' AND CAST(substr(k,7,10) AS INTEGER)<?",Math.floor(nowMs/1000)).run();
          await stmt(env.DB,"DELETE FROM pl_events WHERE id LIKE 'probe:%' AND until_ms<?",nowMs).run();
          for(let i=0;i<loops;i++)if(await archiveSettled(env.DB,nowMs)<500)break;
          for(let i=0;i<loops;i++)if(await expireReceipts15(env.DB,nowMs)<500)break;
        }catch(_){console.warn('Cleanup pending');}
      }
      if(env.DB && utcMin===7){
        await stmt(env.DB,'DELETE FROM pl_dispatch WHERE claimed<?',nowMs-604800000).run().catch(()=>{});
      }
      if(isScaleActive && edgeSecret){
        if(!env.commercial.state.paused)ctx.waitUntil(drain22(env,gasUrl,edgeSecret).catch(()=>console.warn('Payment mirror retry pending')));
        if(Math.floor(nowMs/60000)%cachedPolicy.syncMinutes===0)await scaleSync(env,gasUrl,edgeSecret).catch(e=>console.warn('Sync retry pending',e.message));
        if(!env.commercial.state.paused&&utcMin%30===0){
          const mirror=await callAppsScriptBackend(gasUrl,{action:'cfEdgePullFullMirror',edgeSecret},20000).catch(()=>null);
          if(mirror?.users)await importWallets(env,mirror.users,Number(mirror.syncedAt)||nowMs);
        }
        if(nowUtc.getUTCHours()===1&&utcMin===0){
          await stmt(env.DB,'DELETE FROM pl_slots WHERE until_ms<?',nowMs).run();
          await stmt(env.DB,'DELETE FROM pl_push WHERE ts<?',nowMs-90*86400000).run();
          await stmt(env.DB,'DELETE FROM pl_usage WHERE day<?',new Date(nowMs-35*86400000).toISOString().slice(0,10)).run();
          // Retain compact receipts for replay protection, including delayed offline saves.
        }
      }
      // 1. Recover & drain any pending credit write queue or DLQ from PL_KV (zero lost credits on isolate restart)
      if (edgeSecret && env && env.PL_KV) {
        await recoverAndDrainKvQueuesEdge(env, gasUrl, edgeSecret);
      }
      // 2. Dispatch scheduled FCM pushes
      const sa = parseFcmServiceAccount(env);
      if (!gasUrl || !sa || !env || !env.PL_KV) return;
      await scheduledFeed(env,gasUrl,edgeSecret,Date.now());
    } catch (_) {}
  }
};


// ============================================================================
// v10.25.04 RAZORPAY WEBHOOK HANDLER (₹1,999 Plan • 1,00,000 Credits • 1 Year)
// Set Cloudflare Worker Secret: RAZORPAY_WEBHOOK_SECRET
// Webhook URL: https://api.pocketleadspro.com/razorpay-webhook
// ============================================================================

function resolvePrivateDownloadUrlsEdge(env) {
  const gdriveApkId = String((env && env.GDRIVE_APK_FILE_ID) || "1nkNFvHMC7uwp65oAXvjq4inHddgB29eG").trim();
  const apkUrl = String((env && env.APK_DOWNLOAD_URL) || "").trim() ||
    (gdriveApkId ? ("https://drive.usercontent.google.com/download?id=" + encodeURIComponent(gdriveApkId) + "&export=download&confirm=t") : "");
  return { apkUrl };
}

async function verifyRazorpaySigEdge(rawBody, receivedHex, secret) {
  const enc = new TextEncoder();
  const key = await crypto.subtle.importKey("raw", enc.encode(secret), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
  const sigBuf = await crypto.subtle.sign("HMAC", key, enc.encode(rawBody));
  const expectedHex = Array.from(new Uint8Array(sigBuf)).map(b => b.toString(16).padStart(2, "0")).join("");
  if (expectedHex.length !== receivedHex.length) return false;
  let diff = 0;
  for (let i = 0; i < expectedHex.length; i++) diff |= expectedHex.charCodeAt(i) ^ receivedHex.toLowerCase().charCodeAt(i);
  return diff === 0;
}

// Checkout 22: the authenticated account, not provider notes or payer contact, owns the order.
async function init22(db){
 if(!await db.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name='pl_pay22'").first())await db.batch(paymentDDL22.map(s=>db.prepare(s)));
}
function price22(kind,n){
 if(kind==='annual'&&n===1)return 199900;
 if(kind==='slots'&&Number.isSafeInteger(n)&&n>=5&&n<=Math.floor(999999999/120000))return n*(n>=10?120000:140000);
 return 0;
}
function ready22(env){
 return /^rzp_(live|test)_[A-Za-z0-9]+$/.test(env.RAZORPAY_KEY_ID||'')&&!!env.RAZORPAY_KEY_SECRET&&String(env.RAZORPAY_WEBHOOK_SECRET||'').length>=8;
}
async function checkout22(env,k,p,action){
 const db=env.DB;
 if(!scaleOn(env)||!db||!ready22(env))return jsonResponse({status:'unavailable',message:'Checkout is not configured.'},503);
 await init22(db);
 if(action==='paymentstatus22'){
  const row=await stmt(db,'SELECT paid,mirrored,kind FROM pl_pay22 WHERE id=? AND k=?',String(p.orderId||''),k).first();
  return jsonResponse(row?{status:'ok',paid:!!row.paid,mirrored:!!row.mirrored,kind:row.kind}:{status:'invalid'});
 }
 const kind=p.product,n=p.quantity,amount=price22(kind,n);
 if(!amount)return jsonResponse({status:'invalid',message:'Select the annual plan or at least five slots.'},400);
 const a=await wallet(env,k),profile=JSON.parse(a?.profile||'{}');
 if(!a||a.phone!==k||(!active18(a,env)&&!(kind==='annual'&&/^(active|expired)$/i.test(profile.status)&&/^\d{4}-\d\d-\d\d$/.test(profile.expiry)&&profile.expiry<new Date(Date.now()+19800000).toISOString().slice(0,10)))||kind==='annual'&&a.unlimited)
  return jsonResponse({status:'denied',message:'Please check account eligibility with support.'},403);
 // Verify the registered email and partner status before accepting money.
 const check=await callAppsScriptBackend(env.GAS_BACKEND_URL||DEFAULT_GAS_BACKEND_URL,{action:'paycheck22',key:k,kind,edgeSecret:getConfiguredEdgeSecret(env)},12000);
 if(check?.status!=='ok')return jsonResponse({status:'unavailable',message:check?.status==='denied'?check.message:'Account check unavailable. No order placed.'});
 const now=Date.now();
 const respond=id=>jsonResponse({status:'ok',orderId:id,amount,currency:'INR',checkoutKey:env.RAZORPAY_KEY_ID,product:kind,quantity:n});
 const prev=await stmt(db,'SELECT id FROM pl_pay22 WHERE k=? AND kind=? AND qty=? AND amount=? AND paid IS NULL AND created>? ORDER BY created DESC LIMIT 1',k,kind,n,amount,now-600000).first();
 if(prev)return respond(prev.id);
 const ctrl=new AbortController(),timer=setTimeout(()=>ctrl.abort(),12000);
 try{
  const r=await fetch('https://api.razorpay.com/v1/orders',{method:'POST',redirect:'manual',signal:ctrl.signal,
    headers:{Authorization:'Basic '+btoa(env.RAZORPAY_KEY_ID+':'+env.RAZORPAY_KEY_SECRET),'Content-Type':'application/json'},
    body:JSON.stringify({amount,currency:'INR',receipt:'pl22'+crypto.randomUUID().replace(/-/g,''),partial_payment:false})});
  const o=await r.json();
  if(!r.ok||!/^order_[a-zA-Z0-9]+$/.test(o.id)||o.amount!==amount||o.currency!=='INR'||o.status!=='created')throw Error();
  await stmt(db,'INSERT INTO pl_pay22(id,k,phone,kind,qty,amount,created) VALUES(?,?,?,?,?,?,?)',o.id,k,a.phone,kind,n,amount,now).run();
  return respond(o.id);
 }catch{return jsonResponse({status:'error',message:'Could not create checkout. No payment requested.'},502)}
 finally{clearTimeout(timer)}
}
async function handleRazorpayWebhookEdge(request,env,ctx,gasUrl,edgeSecret){
 const sec=String(env.RAZORPAY_WEBHOOK_SECRET||''),db=env.DB;
 if(sec.length<8||!db||!scaleOn(env))return jsonResponse({status:'unavailable'},503);
 const raw=await request.text(),sig=request.headers.get('x-razorpay-signature')||'';
 if(!/^[a-f0-9]{64}$/i.test(sig)||!await verifyRazorpaySigEdge(raw,sig,sec))return jsonResponse({status:'denied'},401);
 let b;try{b=JSON.parse(raw)}catch{return jsonResponse({status:'invalid'},400)}
 if(!['payment.captured','order.paid'].includes(b?.event))return jsonResponse({status:'ignored'});
 const p=b.payload?.payment?.entity,o=b.payload?.order?.entity;
 if(!p||p.status!=='captured'||p.captured!==true||!/^pay_[A-Za-z0-9]+$/.test(p.id)||!/^order_[a-zA-Z0-9]+$/.test(p.order_id)||p.currency!=='INR'||p.amount_refunded>0||
  (b.event==='order.paid'&&(!o||o.id!==p.order_id||o.status!=='paid'||o.amount!==p.amount||o.currency!=='INR'||o.amount_paid!==p.amount)))return jsonResponse({status:'ignored'});
 await init22(db);
 const row=await stmt(db,'SELECT * FROM pl_pay22 WHERE id=?',p.order_id).first();
 if(!row)return jsonResponse({status:'unrelated_order'});
 if(p.amount!==row.amount||p.amount!==price22(row.kind,row.qty))return jsonResponse({status:'mismatch'},409);
 if(row.paid)return jsonResponse({status:row.pid===p.id?'duplicate':'review'},row.pid===p.id?200:409);
 const now=Date.now(),token=crypto.randomUUID(),annual=row.kind==='annual',today=new Date(now+19800000).toISOString().slice(0,10);
 // The claim token only matches the winner of the guarded UPDATE. D1 batch is atomic.
 const match="EXISTS (SELECT 1 FROM pl_pay22 WHERE id=? AND claim=?)";
 const ops=[
 stmt(db,'UPDATE pl_pay22 SET pid=?,paid=?,claim=? WHERE id=? AND paid IS NULL AND EXISTS(SELECT 1 FROM pl_accounts WHERE k=? AND phone=?)',p.id,now,token,row.id,row.k,row.phone),
 annual?stmt(db,`UPDATE pl_accounts SET balance=balance+100000,dirty=1,next_sync=0,stamp=max(stamp,?),
 enabled=CASE WHEN lower(coalesce(json_extract(profile,'$.status'),'')) IN ('active','expired') THEN 1 ELSE enabled END,
 profile=json_set(profile,'$.plan','PocketLeads PRO 1 year','$.expiry',date(max(?,coalesce(date(json_extract(profile,'$.expiry')),?)),'+365 days'),
 '$.status',CASE WHEN lower(json_extract(profile,'$.status'))='expired' THEN 'active' ELSE json_extract(profile,'$.status') END)
 WHERE k=? AND phone=? AND ${match}`,now,today,today,row.k,row.phone,row.id,token):
 stmt(db,`INSERT INTO pl_partners(phone,parent,slots,sold,creator,stamp) SELECT ?,'',?,0,'checkout',? WHERE ${match}
 ON CONFLICT(phone) DO UPDATE SET slots=coalesce(slots,0)+excluded.slots,stamp=excluded.stamp`,row.phone,row.qty,now,row.id,token),
 stmt(db,"UPDATE pl_pay22 SET expiry=(SELECT json_extract(profile,'$.expiry') FROM pl_accounts WHERE k=?) WHERE id=? AND claim=?",row.k,row.id,token),
 stmt(db,"SELECT pid FROM pl_pay22 WHERE id=?",row.id)];
 const result=await db.batch(ops);
 if(result[3].results[0]?.pid!==p.id)return jsonResponse({status:'review'},503);
 if(result[0].meta.changes>0){
  clearUserEdgeCaches(row.phone);
  ctx.waitUntil(drain22(env,gasUrl,edgeSecret).catch(()=>console.warn('Payment sync queued')));
  ctx.waitUntil(dispatchSilentSyncPushEdge(env,[row.phone],'payment').catch(()=>{}));
 }
 return jsonResponse({status:'ok'});
}
async function drain22(env,url,secret){
 if(!env.DB||!secret||!env.RAZORPAY_WEBHOOK_SECRET)return;
 const db=env.DB,now=Date.now();
 await init22(db);
 const jobs=(await stmt(db,`UPDATE pl_pay22 SET attempt=? WHERE id IN
 (SELECT id FROM pl_pay22 WHERE mirrored=0 AND paid IS NOT NULL AND attempt<=? ORDER BY paid LIMIT 8) RETURNING *`,now+120000,now).all()).results;
 if(!jobs.length)return;
 const payload=JSON.stringify(jobs.map(({id,k,pid,kind,qty,amount,paid,expiry})=>({id,k,pid,kind,qty,amount,paid,expiry})));
 const res=await callAppsScriptBackend(url,{action:'paymirror22',edgeSecret:secret,payload,proof:await hmacSha256HexEdge(secret,'mirror22:'+payload)},32000);
 if(res?.status==='ok'&&Array.isArray(res.done)){
  const done=jobs.filter(j=>res.done.includes(j.id));
  if(done.length){
   await db.batch(done.map(j=>stmt(db,'UPDATE pl_pay22 SET mirrored=1 WHERE id=? AND pid=?',j.id,j.pid)));
   for(const j of done){
    clearUserEdgeCaches(j.k);edgePartnerDashCache.delete(j.k);
    if(env.PL_KV)await env.PL_KV.delete('partner_dash_'+j.k).catch(()=>{});
   }
   await scaleSync(env,url,secret);
  }
 }
}

// Android package download.
async function handleDirectAppDownloadEdge(request, env, reqUrl) {
  // Serve only the APK pinned to the approved live metadata. Never forward a warning page.
  const cache=caches.default;
  const filename="PocketLeads-PRO.apk",mime="application/vnd.android.package-archive";
  let resp,live;
  try{
    const m=await asset283(env,'ota-version.json',reqUrl.searchParams.has('v')?0:30);
    if(!m.ok)throw Error();
    live=await m.json();
    if(live.channel!=='live')throw Error();
  }catch(_){return new Response('Live release unavailable. Retry shortly.',{status:503});}
  const hash=String(live.apkSha256||'');
  const requested=reqUrl.searchParams.get('v'),digest=reqUrl.searchParams.get('sha256');
  if((requested!==null&&requested!==String(live.versionCode))||(digest!==null&&digest!==hash)){
    edgeOtaMetaCacheByChannel.live={data:null,expiresAt:0};
    return new Response('Release changed. Refresh and confirm the current version.',{status:409,headers:{'Cache-Control':'no-store'}});
  }
  if(reqUrl.searchParams.get('verifyOnly')==='1'){
    const ok=requested&&digest&&/^[a-f0-9]{64}$/i.test(hash);
    return new Response(null,{status:ok?204:409,headers:{'Cache-Control':'no-store'}});
  }
  const cacheKey=new Request(reqUrl.origin+'/download/apk?release='+encodeURIComponent(hash||live.buildId),{method:'GET'});
  const cached=await cache.match(cacheKey).catch(()=>null);
  if(cached)return cached;
  if(hash){
    if(!live.approvedBeta||!/^[0-9a-f]{64}$/.test(hash))return new Response('Invalid release',{status:503});
    const repo=String(env.OTA_GITHUB_REPO||'sh491333-arch/pocketleads-ota');
    if(!/^[a-z0-9_.-]+\/[a-z0-9_.-]+$/i.test(repo))return new Response('Release configuration missing',{status:503});
    resp=await fetch('https://github.com/'+repo+'/releases/download/android-'+hash+'/'+filename,{redirect:'follow'});
  }else{
    // Legacy production APK until the first pinned promotion.
    const id=String(env.GDRIVE_APK_FILE_ID||'1nkNFvHMC7uwp65oAXvjq4inHddgB29eG');
    resp=await fetch('https://drive.usercontent.google.com/download?id='+encodeURIComponent(id)+'&export=download',{redirect:'follow'});
  }
  if(!resp.ok||/html/i.test(resp.headers.get('content-type')||''))return new Response('Download unavailable. Check the release in Support.',{status:502});
  const data=await resp.arrayBuffer();
  if(data.byteLength<1024||new DataView(data).getUint16(0)!==0x504b)return new Response('Invalid download',{status:502});
  if(hash){
    const actual=Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',data)),b=>b.toString(16).padStart(2,'0')).join('');
    if(actual!==hash)return new Response('Release integrity check failed',{status:502});
  }
  resp=new Response(data);
  const outHeaders = new Headers();
  outHeaders.set("Content-Type", mime);
  outHeaders.set("Content-Disposition", `attachment; filename="${filename}"`);
  const cl = resp.headers.get("content-length");
  if (cl) outHeaders.set("Content-Length", cl);
  outHeaders.set("Cache-Control", "public, max-age=600");
  const finalResp = new Response(resp.body, { status: 200, headers: outHeaders });
  try {
    await cache.put(cacheKey, finalResp.clone());
  } catch (_) {}
  return finalResp;
}
