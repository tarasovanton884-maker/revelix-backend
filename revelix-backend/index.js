const express = require("express");
const cors = require("cors");
const { createClient } = require("@supabase/supabase-js");
const Stripe = require("stripe");
const fs = require("fs");
const path = require("path");

const app = express();
const PORT = process.env.PORT || 3000;
const BACKEND_BUILD = "v43-dca-state-safety";

console.log(`[BUILD] ${BACKEND_BUILD}`);

app.use(cors());
app.use(express.json());

// Keep the default below the upcoming 1.4 release. After 1.4 is available,
// set REVELIX_MIN_APP_VERSION=1.4 in the deployed backend environment.
const APP_MINIMUM_VERSION = process.env.REVELIX_MIN_APP_VERSION || "1.5";
const APP_LATEST_VERSION = process.env.REVELIX_LATEST_APP_VERSION || APP_MINIMUM_VERSION;
const APP_UPDATE_URL =
  process.env.REVELIX_UPDATE_URL ||
  "https://apps.apple.com/us/app/revelix-bitcoin-clarity/id6761470341";

const CACHE = new Map();
const INFLIGHT = new Map();
let LAST_GOOD_TICKER = null;

// DCA is a tactical layer, but its UI status should not flicker on every
// small price update. Keep the current support anchor and status stable until
// a competing read persists or a confirmed support break invalidates it.
const DCA_STATE = {
  stableStatus: null,
  stableResult: null,
  pendingStatus: null,
  pendingStatusCount: 0,
  pendingStatusSinceAt: 0,
  lastStatusCommitAt: 0,
  stableSupportLevel: null,
  stableSupportAnchorPrice: null,
};

const DCA_STATUS_CONFIRMATION_SNAPSHOTS = 2;
// Two matching reads should not be enough to flip the card instantly when
// polling happens in quick succession. Keep ordinary status changes visible
// for a short dwell period; confirmed breaks still commit immediately.
const DCA_STATUS_MIN_DWELL_MS = 30 * 1000;
// A candle body only a few dollars below live price is not a meaningful
// support zone. Keep a real discount between price and the selected anchor so
// normal tick movement cannot manufacture a new "support" level.
const DCA_MIN_MEANINGFUL_SUPPORT_GAP_PCT = 0.75;
// A large displacement below the active anchor is an invalidation even
// before two completed 4H closes are available. This prevents a violent move
// from keeping yesterday's DCA tier alive while a new zone is still forming.
const DCA_HARD_DISPLACEMENT_PCT = 2.0;
const DCA_HARD_DISPLACEMENT_ATR_MULTIPLIER = 0.85;
// ATR may expand during a selloff, but it must not make the invalidation
// threshold so wide that an old support survives a clearly broken move.
// Keep the live-price invalidation bounded and deterministic.
const DCA_HARD_DISPLACEMENT_MAX_PCT = 3.0;

function getDcaHardDisplacementPct(atr14Pct) {
  const safeAtr = Number.isFinite(atr14Pct) && atr14Pct > 0 ? atr14Pct : 2.5;
  return Math.min(
    DCA_HARD_DISPLACEMENT_MAX_PCT,
    Math.max(DCA_HARD_DISPLACEMENT_PCT, safeAtr * DCA_HARD_DISPLACEMENT_ATR_MULTIPLIER)
  );
}

function getDcaAnchorExpiryDistancePct() {
  const stableTier = DCA_STATE.stableStatus || "";
  const stableMacroTier = DCA_STATE.stableResult?.dcaTier || "";
  const deepAnchorActive =
    stableTier === "Strong DCA Zone" ||
    stableTier === "Core Accumulation Zone" ||
    stableMacroTier === "Strong" ||
    stableMacroTier === "Core";
  return deepAnchorActive
    ? DCA_MAX_DEEP_ENTRY_DISTANCE_PCT
    : DCA_MAX_TACTICAL_ENTRY_DISTANCE_PCT;
}

function isDcaAnchorExpired(price, supportLevel) {
  return Number.isFinite(price) && Number.isFinite(supportLevel) &&
    price >= supportLevel * (1 + getDcaAnchorExpiryDistancePct() / 100);
}
// A tactical DCA zone must expire once price has moved materially above it.
// Volatility may widen the structural calculations, but it must not turn an
// old support into an active buy signal five percent below live price.
const DCA_MAX_TACTICAL_ENTRY_DISTANCE_PCT = 2.5;
// A sharp liquidation rebound may travel a little farther before the app is
// polled. Keep this separate from ordinary tactical-entry distance: it still
// requires a completed bullish reaction candle and remains small-only.
const DCA_MAX_TACTICAL_REBOUND_DISTANCE_PCT = 4.0;
// A structural level farther than this is useful as macro context, but it is
// not a local DCA support. Never present a distant multi-percent gap as the
// "nearest" actionable zone after a liquidation.
const DCA_MAX_LOCAL_SUPPORT_DISTANCE_PCT = 5.0;
// Strong/Core higher-timeframe zones may remain actionable a little farther
// away, but even those zones need a finite entry window. Keep this aligned
// with the intended five-percent deep-zone allowance.
const DCA_MAX_DEEP_ENTRY_DISTANCE_PCT = 5.0;
// Do not churn the active structural anchor on every small move. A candidate
// must be materially separated from the previous anchor before it can become
// a new zone; at BTC prices this prevents a roughly $1k move from creating a
// fresh support by itself. Two percent is intentionally used here only for
// re-anchoring, not for reclaiming an existing support.
const DCA_MIN_REANCHOR_DISTANCE_PCT = 2.0;

// A reclaim is a live state transition, not a candle-close confirmation.
// Once a recent candle has actually touched the active support and live price
// is back above it, the system may restore a tactical DCA read immediately.
// This is deliberately capped to the deep-zone window so an old support
// cannot be revived weeks later after a completely different move.
function hasRecentDcaSupportReclaim(h4Klines, supportLevel, price, atr14Pct) {
  if (!Array.isArray(h4Klines) || !h4Klines.length ||
      !Number.isFinite(supportLevel) || supportLevel <= 0 ||
      !Number.isFinite(price) || price < supportLevel) return false;
  const safeAtr = Number.isFinite(atr14Pct) && atr14Pct > 0 ? atr14Pct : 2.5;
  const touchTolerancePct = Math.max(safeAtr * 0.45, 0.9);
  const recent = h4Klines.slice(-4).map((candle) => ({
    high: number(candle?.[2], null),
    low: number(candle?.[3], null),
  })).filter((candle) => Number.isFinite(candle.high) && Number.isFinite(candle.low));
  const touched = recent.some((candle) =>
    candle.low <= supportLevel * (1 + touchTolerancePct / 100) &&
    candle.high >= supportLevel * (1 - touchTolerancePct / 100)
  );
  const distancePct = ((price - supportLevel) / price) * 100;
  return touched && distancePct <= DCA_MAX_DEEP_ENTRY_DISTANCE_PCT;
}

// User-facing endpoints should not wait indefinitely for a stale snapshot to
// refresh. Give a refresh a short chance to finish; if an upstream is slow,
// return the last good snapshot and let the next request receive the refresh.
const USER_SNAPSHOT_REFRESH_WAIT_MS = 2500;

// These feeds are supplementary to the live Binance price. A slow sentiment or
// dominance provider must never hold the dashboard hostage for several retries.
const OPTIONAL_UPSTREAM_TIMEOUT_MS = 2500;
const OPTIONAL_UPSTREAM_ATTEMPTS = 1;

// Binance public market data is intentionally routed through Binance's dedicated
// market-data-only host. Binance explicitly recommends this endpoint for public
// market data, and keeping it separate from the general API reduces exposure to
// unrelated traffic on the main API edge. It can be overridden from Render if needed.
const BINANCE_MARKET_BASE_URL =
  process.env.BINANCE_MARKET_BASE_URL || "https://data-api.binance.vision";

// Global Binance backoff state. A single 429/418 applies to the outbound IP, not
// to one endpoint, so every Binance request must respect the same cooldown.
// Keep a small concurrency cap instead of serializing every endpoint. The app
// requests several independent Binance datasets during a cold start; full
// serialization makes the dashboard wait unnecessarily while still not adding
// meaningful safety beyond a bounded queue.
const BINANCE_MAX_CONCURRENT_REQUESTS = Math.max(
  1,
  Math.min(3, Number(process.env.BINANCE_MAX_CONCURRENT_REQUESTS) || 3)
);
let BINANCE_ACTIVE_REQUESTS = 0;
const BINANCE_WAITING_REQUESTS = [];

const BINANCE_RATE_STATE = {
  cooldownUntil: 0,
  lastStatus: null,
  lastRetryAfterSec: null,
  lastUsedWeight1m: null,
  lastRateEventAt: 0,
  lastSuccessfulAt: 0,
  lastLogAt: 0,
};

const BINANCE_SOFT_WEIGHT_LIMIT = Math.max(1000, Number(process.env.BINANCE_SOFT_WEIGHT_LIMIT) || 5200);
const BINANCE_DEFAULT_429_COOLDOWN_MS = 60 * 1000;
const BINANCE_DEFAULT_418_COOLDOWN_MS = 10 * 60 * 1000;
const BINANCE_COOLDOWN_LOG_INTERVAL_MS = 60 * 1000;

// Render's filesystem is ephemeral outside the mounted disk. Use /var/data
// as the safe default so a deploy cannot silently move state into /tmp and
// reset the DCA anchor. Explicit per-file paths still take precedence.
const RENDER_DATA_DIR = process.env.RENDER_DISK_MOUNT_PATH || "/var/data";
const ATTRACTIVENESS_CACHE_FILE =
  process.env.ATTRACTIVENESS_CACHE_FILE ||
  path.join(RENDER_DATA_DIR, "revelix_attractiveness_cache.json");
const MARKET_CYCLE_STATE_CACHE_FILE =
  process.env.MARKET_CYCLE_STATE_CACHE_FILE ||
  path.join(RENDER_DATA_DIR, "revelix_market_cycle_state.json");
const DCA_STATE_CACHE_FILE =
  process.env.DCA_STATE_CACHE_FILE ||
  path.join(RENDER_DATA_DIR, "revelix_dca_state.json");
// Bump this whenever the DCA anchor lifecycle changes. A persisted state from
// an older lifecycle must never be allowed to keep an obsolete support alive.
const DCA_STATE_SCHEMA_VERSION = 6;


function isValidTicker(ticker) {
  const price = Number(ticker?.lastPrice);
  return Number.isFinite(price) && price > 0;
}

const SUPABASE_URL = process.env.SUPABASE_URL;
const SUPABASE_SERVICE_ROLE_KEY = process.env.SUPABASE_SERVICE_ROLE_KEY;

if (!SUPABASE_URL || !SUPABASE_SERVICE_ROLE_KEY) {
  console.warn("Missing SUPABASE_URL or SUPABASE_SERVICE_ROLE_KEY");
}

const supabase =
  SUPABASE_URL && SUPABASE_SERVICE_ROLE_KEY
    ? createClient(SUPABASE_URL, SUPABASE_SERVICE_ROLE_KEY)
    : null;

// Stripe is server-only. Keep the secret key in the deployment environment,
// never in source code or the frontend bundle.
const STRIPE_SECRET_KEY = process.env.STRIPE_SECRET_KEY;
const STRIPE_PRICE_ID = process.env.STRIPE_PRICE_ID || "price_1UhqryFw6w0wEl8kZxo0n84K";
const STRIPE_SUCCESS_URL = process.env.STRIPE_SUCCESS_URL || "http://localhost:8081/?checkout=success";
const STRIPE_CANCEL_URL = process.env.STRIPE_CANCEL_URL || "http://localhost:8081/?checkout=cancelled";
const stripe = STRIPE_SECRET_KEY ? new Stripe(STRIPE_SECRET_KEY) : null;

if (!STRIPE_SECRET_KEY) {
  console.warn("Missing STRIPE_SECRET_KEY; billing endpoints are disabled");
}

const PUSH_RUNTIME_STATE = {
  lastVariantIndexByType: {},
  lastSignal: null,
  lastRisk: null,
  lastPhase: null,
  lastAntiFomo: false,
  lastClarity: null,
  lastRiskState: null,
  lastRiskLevel: null,
};

const INTELLIGENCE_STATE = {
  stableBias: "Neutral",
  stableBiasConfidence: 58,
  stableAttractiveness: null,
  pendingBias: null,
  pendingBiasCount: 0,

  // Stabilizes Intelligence risk labels so one noisy snapshot does not flip the UI.
  stableRiskState: null,
  pendingRiskState: null,
  pendingRiskStateCount: 0,
  lastRiskStateEvaluationAt: 0,
  lastRiskStateCommitAt: 0,

  // Stabilizes the derived Intelligence risk level so brief spikes do not flash in the UI.
  stableRiskLevel: null,
  pendingRiskLevel: null,
  pendingRiskLevelCount: 0,
  lastRiskLevelEvaluationAt: 0,
  lastRiskLevelCommitAt: 0,

  // Stabilizes early risk warning so it turns on with confirmation and turns off slowly.
  stableEarlyRiskLabel: null,
  pendingEarlyRiskLabel: null,
  pendingEarlyRiskCount: 0,
  lastEarlyRiskEvaluationAt: 0,
  lastEarlyRiskCommitAt: 0,

  // Stabilizes the dashboard investor signal so it behaves like a longer-term model.
  stableDashboardSignal: null,
  pendingDashboardSignal: null,
  pendingDashboardSignalCount: 0,
  lastDashboardSignalEvaluationAt: 0,
  lastDashboardSignalCommitAt: 0,

  // Stabilizes Dashboard trend so price bounces do not instantly become Bullish.
  stableDashboardTrend: null,
  pendingDashboardTrend: null,
  pendingDashboardTrendCount: 0,
  lastDashboardTrendEvaluationAt: 0,
  lastDashboardTrendCommitAt: 0,

  // Stabilizes Intelligence medium-term regime so it behaves like a real medium timeframe.
  stableMediumTermRegime: null,
  pendingMediumTermRegime: null,
  pendingMediumTermRegimeCount: 0,
  lastMediumTermRegimeEvaluationAt: 0,
  lastMediumTermRegimeCommitAt: 0,

  lastUpdatedAt: 0,
  lastBiasCommitAt: 0,
  lastBiasEvaluationAt: 0,
  lastBiasConfidenceCommitAt: 0,
  lastAttractivenessCommitAt: 0,
  bootstrapped: false,
};


const WYCKOFF_STATE = {
  stablePhase: null,
  pendingPhase: null,
  pendingPhaseCount: 0,
  lastEvaluationAt: 0,
  lastCommitAt: 0,
};

// Macro Market Phase is intentionally slower than Wyckoff. It keeps a stable
// phase while a competing phase is only marginally ahead, then commits only
// after the new read has persisted for multiple evaluation windows.
const MARKET_CYCLE_STATE = {
  stablePhase: null,
  pendingPhase: null,
  pendingPhaseCount: 0,
  pendingSinceAt: 0,
  lastEvaluationAt: 0,
  lastCommitAt: 0,
  lastPersistAt: 0,
};

const PUSH_TEXTS = {
  signal_up: [
    ["New market read available", "Revelix updated the latest investor view."],
    ["Investor view refreshed", "Open Revelix to review the current setup."],
    ["Setup review updated", "The latest market read is ready inside Revelix."],
    ["Fresh structure check", "See how the investor model reads this move."],
  ],
  signal_down: [
    ["Market caution updated", "Revelix detected a less supportive setup."],
    ["Risk tone changed", "Open Revelix to review the current market read."],
    ["Structure looks weaker", "Check the latest investor view inside Revelix."],
    ["Caution level refreshed", "See what changed in the latest Revelix update."],
  ],
  risk: [
    ["Entry risk updated", "Review the latest risk read in Revelix."],
    ["Risk profile changed", "Open Revelix to check the current setup."],
    ["Market risk shifted", "See the latest structure read inside Revelix."],
    ["Risk check refreshed", "Revelix has a new risk update ready."],
  ],
  fomo: [
    ["Anti-FOMO triggered", "Stay selective and review the setup."],
    ["Fast move detected", "Check whether entry quality still holds."],
    ["Momentum picked up", "Revelix is flagging a faster market move."],
    ["Chasing risk changed", "Open Revelix before reacting to the move."],
  ],
  phase_markup: [
    ["Expansion read updated", "Check the latest market phase in Revelix."],
    ["Upside structure changed", "Open Revelix to review the new phase read."],
    ["Market phase refreshed", "See how Revelix reads the current expansion."],
  ],
  phase_distribution: [
    ["Distribution read updated", "Review the latest structure check in Revelix."],
    ["Top-side risk changed", "Open Revelix to see the current phase read."],
    ["Market phase warning", "Check how Revelix reads the broader setup."],
  ],
  phase_markdown: [
    ["Markdown read updated", "Review the latest downside structure in Revelix."],
    ["Downside structure changed", "Open Revelix to check the current phase."],
    ["Market pressure updated", "See the latest phase assessment in Revelix."],
  ],
  phase_accumulation: [
    ["Accumulation read updated", "Check the latest base-building view in Revelix."],
    ["Value zone read changed", "Open Revelix to review the current setup."],
    ["Market base check", "See how Revelix reads the accumulation zone."],
  ],
  reminder: [
    ["Revelix market check", "Your latest BTC read is ready."],
    ["BTC structure update", "Open Revelix for the current investor view."],
    ["Market check-in", "Review the latest BTC setup in Revelix."],
    ["Revelix update", "The current market read is ready to review."],
    ["Investor read refreshed", "Check today's BTC structure in Revelix."],
    ["BTC setup review", "Open Revelix to see the latest market view."],
  ],
};

function setCache(key, value, ttlMs) {
  CACHE.set(key, {
    value,
    expiresAt: Date.now() + ttlMs,
  });
}

function getCache(key, allowStale = false) {
  const entry = CACHE.get(key);
  if (!entry) return null;

  const isExpired = Date.now() > entry.expiresAt;

  if (isExpired && !allowStale) {
    return null;
  }

  return entry.value;
}

function getDataHealth(items = []) {
  const total = items.length;
  const live = items.filter((item) => item.status === "live").length;
  const stale = items.filter((item) => item.status === "stale").length;
  const missing = items.filter((item) => item.status === "missing").length;

  let status = "live";

  if (missing === total) {
    status = "broken";
  } else if (missing > 0) {
    status = "partial";
  } else if (stale > 0) {
    status = "stale";
  }

  return {
    status,
    live,
    stale,
    missing,
    total,
    checkedAt: new Date().toISOString(),
  };
}

async function withCache(key, ttlMs, fn, options = {}) {
  const { allowStaleOnError = false } = options;

  const cached = getCache(key);
  if (cached !== null) return cached;

  if (INFLIGHT.has(key)) {
    return INFLIGHT.get(key);
  }

  const promise = (async () => {
    try {
      const fresh = await fn();
      if (fresh !== null && fresh !== undefined) {
        setCache(key, fresh, ttlMs);
      }
      return fresh;
    } catch (error) {
      if (allowStaleOnError) {
        const stale = getCache(key, true);
        if (stale !== null) {
          console.warn(`Using stale cache for ${key}:`, error.message);
          return stale;
        }
      }
      throw error;
    } finally {
      INFLIGHT.delete(key);
    }
  })();

  INFLIGHT.set(key, promise);
  return promise;
}

// Refreshes one cache entry with in-flight deduplication. This is kept separate
// from request handling so a slow upstream API never has to block an app screen
// when a previously successful snapshot is already available.
function refreshCacheInBackground(key, ttlMs, fn, options = {}) {
  const { allowStaleOnError = true } = options;

  if (INFLIGHT.has(key)) {
    return INFLIGHT.get(key);
  }

  const promise = (async () => {
    try {
      const fresh = await fn();
      if (fresh !== null && fresh !== undefined) {
        setCache(key, fresh, ttlMs);
      }
      return fresh;
    } catch (error) {
      const stale = getCache(key, true);
      if (allowStaleOnError && stale !== null) {
        console.warn(`Background refresh kept stale cache for ${key}:`, error.message);
        return stale;
      }
      throw error;
    } finally {
      INFLIGHT.delete(key);
    }
  })();

  INFLIGHT.set(key, promise);
  return promise;
}

// Stale-while-revalidate for user-facing screens:
// 1) fresh snapshot -> return immediately;
// 2) expired but valid snapshot -> return immediately and refresh in background;
// 3) no snapshot yet -> wait once for the initial calculation.
async function withStaleWhileRevalidate(key, ttlMs, fn, options = {}) {
  const staleWaitMs = Number.isFinite(Number(options.staleWaitMs))
    ? Math.max(0, Number(options.staleWaitMs))
    : USER_SNAPSHOT_REFRESH_WAIT_MS;
  const fresh = getCache(key);
  if (fresh !== null) {
    return { value: fresh, cacheStatus: "fresh" };
  }

  const stale = getCache(key, true);
  if (stale !== null) {
    const refreshPromise = refreshCacheInBackground(key, ttlMs, fn, options);
    refreshPromise.catch((error) => {
      console.warn(`Background refresh failed for ${key}:`, error.message);
    });

    // Prefer a fresh result when it is already close, but never make the app
    // wait through a slow upstream retry cycle just to refresh an old snapshot.
    try {
      const refreshed = await Promise.race([
        refreshPromise,
        new Promise((resolve) => setTimeout(() => resolve(null), staleWaitMs)),
      ]);

      if (refreshed !== null && refreshed !== undefined) {
        return { value: refreshed, cacheStatus: "refreshed" };
      }
    } catch (error) {
      // The stale snapshot remains the safe fallback for transient upstream
      // failures. The background promise already logs its own failure.
    }

    return { value: stale, cacheStatus: "stale" };
  }

  const value = await refreshCacheInBackground(key, ttlMs, fn, options);
  return { value, cacheStatus: "initial" };
}

function logEndpointTiming(name, startedAt, cacheStatus) {
  const durationMs = Date.now() - startedAt;
  console.log(`[PERF] ${name} ${durationMs}ms cache=${cacheStatus || "unknown"}`);
}

// Keeps the visible BTC price synchronized across all main screens without
// changing any screen's analytical calculations. Cached screen payloads may
// contain an older price, so the response overlays only the latest shared
// Binance ticker price at send time.
function getUnifiedDisplayTicker() {
  const freshTicker = getCache("binance_ticker_24h");
  const latestTicker =
    freshTicker ||
    getCache("binance_ticker_24h", true) ||
    LAST_GOOD_TICKER;

  if (!freshTicker) {
    fetchBinanceTicker24h().catch((error) => {
      console.warn("Unified display price refresh failed:", error.message);
    });
  }

  return isValidTicker(latestTicker) ? latestTicker : null;
}

function withUnifiedDisplayPrice(payload) {
  if (!payload || typeof payload !== "object" || Array.isArray(payload)) {
    return payload;
  }

  const ticker = getUnifiedDisplayTicker();
  const latestPrice = number(ticker?.lastPrice, null);

  if (!Number.isFinite(latestPrice) || latestPrice <= 0) {
    return payload;
  }

  return {
    ...payload,
    price: latestPrice,
  };
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function isBinanceMarketUrl(url) {
  try {
    const host = new URL(url).hostname.toLowerCase();
    return host.endsWith("binance.com") || host.endsWith("binance.vision");
  } catch (_error) {
    return false;
  }
}

function parseRetryAfterMs(value) {
  if (!value) return null;

  const seconds = Number(value);
  if (Number.isFinite(seconds) && seconds >= 0) {
    return Math.ceil(seconds * 1000);
  }

  const dateMs = Date.parse(value);
  if (Number.isFinite(dateMs)) {
    return Math.max(0, dateMs - Date.now());
  }

  return null;
}

function getBinanceCooldownRemainingMs(now = Date.now()) {
  return Math.max(0, (BINANCE_RATE_STATE.cooldownUntil || 0) - now);
}

function activateBinanceCooldown(status, retryAfterMs = null, reason = "rate limit") {
  const now = Date.now();
  const fallbackMs =
    status === 418 ? BINANCE_DEFAULT_418_COOLDOWN_MS : BINANCE_DEFAULT_429_COOLDOWN_MS;
  const waitMs = Math.max(1000, Number.isFinite(retryAfterMs) ? retryAfterMs : fallbackMs);
  const nextUntil = now + waitMs;
  const extended = nextUntil > (BINANCE_RATE_STATE.cooldownUntil || 0);

  if (extended) {
    BINANCE_RATE_STATE.cooldownUntil = nextUntil;
  }

  BINANCE_RATE_STATE.lastStatus = status;
  BINANCE_RATE_STATE.lastRetryAfterSec = Math.ceil(waitMs / 1000);
  BINANCE_RATE_STATE.lastRateEventAt = now;

  if (extended || now - (BINANCE_RATE_STATE.lastLogAt || 0) >= BINANCE_COOLDOWN_LOG_INTERVAL_MS) {
    BINANCE_RATE_STATE.lastLogAt = now;
    console.warn(
      `[BINANCE] ${reason}; status=${status}; cooldown=${Math.ceil(
        getBinanceCooldownRemainingMs(now) / 1000
      )}s; usedWeight1m=${BINANCE_RATE_STATE.lastUsedWeight1m ?? "unknown"}`
    );
  }
}

function createBinanceCooldownError() {
  const remainingMs = getBinanceCooldownRemainingMs();
  const error = new Error(`Binance cooldown active (${Math.ceil(remainingMs / 1000)}s remaining)`);
  error.code = "BINANCE_COOLDOWN";
  error.status = BINANCE_RATE_STATE.lastStatus || 429;
  error.retryAfterMs = remainingMs;
  error.silent = true;
  return error;
}

async function fetchJsonWithRetry(url, timeoutMs = 10000, attempts = 3) {
  let lastError = null;

  for (let i = 1; i <= attempts; i += 1) {
    try {
      return await fetchJson(url, timeoutMs);
    } catch (error) {
      lastError = error;

      // Binance explicitly requires clients to stop after 429. Retrying 429/418
      // immediately can escalate or extend an IP ban, so these errors never retry.
      const stopImmediately =
        error?.status === 418 ||
        error?.status === 429 ||
        error?.code === "BINANCE_COOLDOWN";

      if (!error?.silent) {
        console.warn(`Fetch attempt ${i}/${attempts} failed:`, error.message);
      }

      if (stopImmediately || i >= attempts) {
        break;
      }

      await sleep(500 * i);
    }
  }

  throw lastError;
}

async function fetchJson(url, timeoutMs = 10000) {
  const isBinance = isBinanceMarketUrl(url);

  if (!isBinance) {
    return fetchJsonDirect(url, timeoutMs, false);
  }

  return new Promise((resolve, reject) => {
    BINANCE_WAITING_REQUESTS.push({
      task: () => fetchJsonDirect(url, timeoutMs, true),
      resolve,
      reject,
    });
    pumpBinanceRequests();
  });
}

function pumpBinanceRequests() {
  while (
    BINANCE_ACTIVE_REQUESTS < BINANCE_MAX_CONCURRENT_REQUESTS &&
    BINANCE_WAITING_REQUESTS.length > 0
  ) {
    const request = BINANCE_WAITING_REQUESTS.shift();
    BINANCE_ACTIVE_REQUESTS += 1;

    Promise.resolve()
      .then(request.task)
      .then(request.resolve, request.reject)
      .finally(() => {
        BINANCE_ACTIVE_REQUESTS -= 1;
        pumpBinanceRequests();
      });
  }
}

async function fetchJsonDirect(url, timeoutMs = 10000, isBinance = false) {
  if (isBinance && getBinanceCooldownRemainingMs() > 0) {
    throw createBinanceCooldownError();
  }

  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), timeoutMs);

  try {
    const response = await fetch(url, {
      headers: { Accept: "application/json" },
      signal: controller.signal,
    });

    if (isBinance) {
      const usedWeightHeader = response.headers.get("x-mbx-used-weight-1m");
      const usedWeight = usedWeightHeader === null ? null : Number(usedWeightHeader);
      if (Number.isFinite(usedWeight)) {
        BINANCE_RATE_STATE.lastUsedWeight1m = usedWeight;
      }

      if (response.ok) {
        BINANCE_RATE_STATE.lastSuccessfulAt = Date.now();
      }

      if (response.status === 418 || response.status === 429) {
        const retryAfterMs = parseRetryAfterMs(response.headers.get("retry-after"));
        activateBinanceCooldown(
          response.status,
          retryAfterMs,
          response.status === 418 ? "IP ban received" : "rate limit received"
        );

        const error = new Error(
          `Request failed: ${response.status}${
            Number.isFinite(retryAfterMs) ? `; Retry-After ${Math.ceil(retryAfterMs / 1000)}s` : ""
          }`
        );
        error.status = response.status;
        error.retryAfterMs = retryAfterMs;
        throw error;
      }

      // Render egress IPs are shared. If another service using the same outbound IP
      // has already consumed most of Binance's minute budget, stop before 429.
      if (
        response.ok &&
        Number.isFinite(BINANCE_RATE_STATE.lastUsedWeight1m) &&
        BINANCE_RATE_STATE.lastUsedWeight1m >= BINANCE_SOFT_WEIGHT_LIMIT
      ) {
        activateBinanceCooldown(429, 60 * 1000, "soft weight guard activated");
      }
    }

    if (response.status === 429) {
      const error = new Error("Request failed: 429 Too Many Requests");
      error.status = 429;
      throw error;
    }

    if (!response.ok) {
      const error = new Error(`Request failed: ${response.status} ${response.statusText}`);
      error.status = response.status;
      throw error;
    }

    return await response.json();
  } finally {
    clearTimeout(timeout);
  }
}

async function fetchJsonWithStaleFallback(
  url,
  cacheKey,
  timeoutMs = 10000,
  attempts = 3
) {
  try {
    return await fetchJsonWithRetry(url, timeoutMs, attempts);
  } catch (error) {
    const stale = getCache(cacheKey, true);

    if (stale !== null) {
      if (!error?.silent) {
        console.warn(`Fallback to stale cache for ${cacheKey}:`, error.message);
      }
      return stale;
    }

    if (!error?.silent) {
      console.warn(`No stale cache for ${cacheKey}:`, error.message);
    }
    return null;
  }
}

function number(value, fallback = null) {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : fallback;
}

function average(values) {
  if (!Array.isArray(values) || !values.length) return null;
  const valid = values.filter((value) => Number.isFinite(value));
  if (!valid.length) return null;
  return valid.reduce((sum, value) => sum + value, 0) / valid.length;
}

function clamp(value, min, max) {
  if (!Number.isFinite(value)) return min;
  return Math.min(max, Math.max(min, value));
}

function percentChange(current, previous) {
  if (!Number.isFinite(current) || !Number.isFinite(previous) || previous <= 0) {
    return null;
  }
  return ((current - previous) / previous) * 100;
}

function calculateAtrPercent(klines, period) {
  if (!Array.isArray(klines) || klines.length < period + 1) return null;

  const trueRanges = [];
  for (let i = 1; i < klines.length; i += 1) {
    const prevClose = number(klines[i - 1][4]);
    const high = number(klines[i][2]);
    const low = number(klines[i][3]);

    if (!Number.isFinite(prevClose) || !Number.isFinite(high) || !Number.isFinite(low)) continue;

    const trueRange = Math.max(
      high - low,
      Math.abs(high - prevClose),
      Math.abs(low - prevClose),
    );

    trueRanges.push(trueRange);
  }

  const relevant = trueRanges.slice(-period);
  const atr = average(relevant);
  const currentClose = number(klines[klines.length - 1][4]);

  if (!Number.isFinite(atr) || !Number.isFinite(currentClose) || currentClose <= 0) return null;
  return (atr / currentClose) * 100;
}

function getHigh(klines) {
  if (!Array.isArray(klines) || !klines.length) return null;

  const values = klines
    .map((kline) => number(kline[2], null))
    .filter((value) => Number.isFinite(value) && value > 0);

  if (!values.length) return null;

  return Math.max(...values);
}

function getLow(klines) {
  if (!Array.isArray(klines) || !klines.length) return null;

  const values = klines
    .map((kline) => number(kline[3], null))
    .filter((value) => Number.isFinite(value) && value > 0);

  if (!values.length) return null;

  return Math.min(...values);
}

function getClose(klines, fromEnd = 1) {
  if (!Array.isArray(klines) || klines.length < fromEnd) return null;

  const value = number(klines[klines.length - fromEnd]?.[4], null);

  if (!Number.isFinite(value) || value <= 0) return null;

  return value;
}

function getSlice(klines, days) {
  if (!Array.isArray(klines)) return [];
  return klines.slice(-days);
}

function calculateRangePosition(price, high, low) {
  if (!Number.isFinite(price) || !Number.isFinite(high) || !Number.isFinite(low) || high <= low) {
    return null;
  }
  return clamp(((price - low) / (high - low)) * 100, 0, 100);
}

function calculateVolumeRatio(klines) {
  if (!Array.isArray(klines) || klines.length < 31) return null;

  const recent = klines.slice(-7).map((kline) => number(kline[7]));
  const baseline = klines.slice(-30, -7).map((kline) => number(kline[7]));

  const recentAvg = average(recent);
  const baselineAvg = average(baseline);

  if (!Number.isFinite(recentAvg) || !Number.isFinite(baselineAvg) || baselineAvg <= 0) return null;
  return recentAvg / baselineAvg;
}

function minOf(values) {
  const valid = Array.isArray(values)
    ? values.filter((v) => Number.isFinite(v) && v > 0)
    : [];

  if (!valid.length) return null;

  return Math.min(...valid);
}

function maxOf(values) {
  const valid = Array.isArray(values)
    ? values.filter((v) => Number.isFinite(v) && v > 0)
    : [];

  if (!valid.length) return null;

  return Math.max(...valid);
}

function getCloseAtOffset(closes, offsetFromEnd) {
  if (!Array.isArray(closes) || closes.length <= offsetFromEnd) return null;

  const value = closes[closes.length - 1 - offsetFromEnd];
  return Number.isFinite(value) ? value : null;
}

function getPercentile(sortedValues, percentile) {
  if (!Array.isArray(sortedValues) || !sortedValues.length) return null;

  const index = (sortedValues.length - 1) * percentile;
  const lower = Math.floor(index);
  const upper = Math.ceil(index);

  if (lower === upper) return sortedValues[lower];

  const weight = index - lower;
  return sortedValues[lower] * (1 - weight) + sortedValues[upper] * weight;
}

function ratioScore(buyValue, sellValue) {
  const total = buyValue + sellValue;
  if (!total) return 0;
  return ((buyValue - sellValue) / total) * 100;
}

function smoothValue(previous, current, alpha = 0.22) {
  if (!Number.isFinite(previous)) return current;
  if (!Number.isFinite(current)) return previous;
  return previous * (1 - alpha) + current * alpha;
}

function getValuationZone(price, levels) {
  const {
    deepValueUpper,
    accumulationUpper,
    fairValueUpper,
    premiumUpper,
  } = levels;

  if (price <= deepValueUpper) return "deep_value";
  if (price <= accumulationUpper) return "accumulation";
  if (price <= fairValueUpper) return "fair_value";
  if (price <= premiumUpper) return "premium";
  return "overheated";
}

function determineInvestorBiasCandidate({
  valuationZone,
  combinedFlowScore,
  previousBias,
}) {
  let nextBias = "Neutral";

  if (valuationZone === "deep_value") {
    nextBias = combinedFlowScore >= -20 ? "Deep Value" : "Accumulation";
  } else if (valuationZone === "accumulation") {
    nextBias = combinedFlowScore >= -22 ? "Accumulation" : "Fair Value";
  } else if (valuationZone === "fair_value") {
    if (combinedFlowScore <= -40) {
      nextBias = "Distribution Risk";
    } else if (combinedFlowScore >= 26) {
      nextBias = "Accumulation";
    } else {
      nextBias = "Fair Value";
    }
  } else if (valuationZone === "premium") {
    nextBias = combinedFlowScore <= -22 ? "Distribution Risk" : "Fair Value";
  } else {
    nextBias = "Distribution Risk";
  }

  if (previousBias === "Accumulation" && nextBias === "Distribution Risk") {
    return "Fair Value";
  }

  if (previousBias === "Distribution Risk" && nextBias === "Accumulation") {
    return "Fair Value";
  }

  if (previousBias === "Deep Value" && nextBias === "Distribution Risk") {
    return "Fair Value";
  }

  return nextBias;
}

function applyBiasConfirmation(candidateBias, now = Date.now()) {
  const currentStable = INTELLIGENCE_STATE.stableBias || "Neutral";

  if (!candidateBias) {
    return currentStable;
  }

  if (!INTELLIGENCE_STATE.bootstrapped) {
    INTELLIGENCE_STATE.bootstrapped = true;
    INTELLIGENCE_STATE.lastBiasCommitAt = now;
    INTELLIGENCE_STATE.lastBiasEvaluationAt = now;

    if (candidateBias !== currentStable) {
      INTELLIGENCE_STATE.pendingBias = candidateBias;
      INTELLIGENCE_STATE.pendingBiasCount = 1;
    }

    return currentStable;
  }

  if (now - (INTELLIGENCE_STATE.lastBiasEvaluationAt || 0) < INTELLIGENCE_BIAS_EVALUATION_MS) {
    return currentStable;
  }

  INTELLIGENCE_STATE.lastBiasEvaluationAt = now;

  if (candidateBias === currentStable) {
    INTELLIGENCE_STATE.pendingBias = null;
    INTELLIGENCE_STATE.pendingBiasCount = 0;
    return currentStable;
  }

  if (INTELLIGENCE_STATE.pendingBias === candidateBias) {
    INTELLIGENCE_STATE.pendingBiasCount += 1;
  } else {
    INTELLIGENCE_STATE.pendingBias = candidateBias;
    INTELLIGENCE_STATE.pendingBiasCount = 1;
  }

  const enoughSnapshots =
    INTELLIGENCE_STATE.pendingBiasCount >= INTELLIGENCE_BIAS_CONFIRMATION_SNAPSHOTS;
  const enoughTime =
    now - (INTELLIGENCE_STATE.lastBiasCommitAt || 0) >= INTELLIGENCE_MIN_BIAS_CHANGE_MS;

  if (enoughSnapshots && enoughTime) {
    INTELLIGENCE_STATE.stableBias = candidateBias;
    INTELLIGENCE_STATE.pendingBias = null;
    INTELLIGENCE_STATE.pendingBiasCount = 0;
    INTELLIGENCE_STATE.lastBiasCommitAt = now;
    return candidateBias;
  }

  return currentStable;
}

function getRiskStateRank(riskState) {
  const ranks = {
    "Accumulation Opportunity": 0,
    "Constructive Structure": 1,
    "Constructive but Fragile": 2,
    "Neutral Structure": 3,
    "Watchful Structure": 4,
    "Elevated Risk": 5,
    "Late Pump Risk": 6,
  };

  return ranks[riskState] ?? 3;
}

function applyRiskStateConfirmation(candidateRiskState, now = Date.now()) {
  const currentStable =
    INTELLIGENCE_STATE.stableRiskState || candidateRiskState || "Neutral Structure";

  if (!candidateRiskState) {
    return currentStable;
  }

  if (!INTELLIGENCE_STATE.stableRiskState) {
    INTELLIGENCE_STATE.stableRiskState = candidateRiskState;
    INTELLIGENCE_STATE.lastRiskStateCommitAt = now;
    INTELLIGENCE_STATE.lastRiskStateEvaluationAt = now;
    return candidateRiskState;
  }

  const currentRank = getRiskStateRank(currentStable);
  const candidateRank = getRiskStateRank(candidateRiskState);
  const worsening = candidateRank > currentRank;
  const urgentRisk =
    candidateRiskState === "Elevated Risk" ||
    candidateRiskState === "Late Pump Risk";

  if (candidateRiskState === currentStable) {
    INTELLIGENCE_STATE.pendingRiskState = null;
    INTELLIGENCE_STATE.pendingRiskStateCount = 0;
    return currentStable;
  }

  if (now - (INTELLIGENCE_STATE.lastRiskStateEvaluationAt || 0) < INTELLIGENCE_RISK_EVALUATION_MS) {
    return currentStable;
  }

  INTELLIGENCE_STATE.lastRiskStateEvaluationAt = now;

  if (INTELLIGENCE_STATE.pendingRiskState === candidateRiskState) {
    INTELLIGENCE_STATE.pendingRiskStateCount += 1;
  } else {
    INTELLIGENCE_STATE.pendingRiskState = candidateRiskState;
    INTELLIGENCE_STATE.pendingRiskStateCount = 1;
  }

  const accumulationBoundaryShift =
    (currentStable === "Accumulation Opportunity" && candidateRiskState === "Constructive but Fragile") ||
    (currentStable === "Constructive but Fragile" && candidateRiskState === "Accumulation Opportunity");

  let requiredSnapshots = worsening ? INTELLIGENCE_RISK_WORSENING_CONFIRMATION_SNAPSHOTS : INTELLIGENCE_RISK_CONFIRMATION_SNAPSHOTS;
  let requiredTime = worsening ? INTELLIGENCE_MIN_RISK_WORSENING_CHANGE_MS : INTELLIGENCE_MIN_RISK_CHANGE_MS;

  // This boundary sits exactly where BTC can chop around value-zone thresholds.
  // Require a bit more confirmation both ways so Risk State does not blink every few snapshots.
  if (accumulationBoundaryShift) {
    requiredSnapshots = 5;
    requiredTime = 20 * 60 * 1000;
  }

  const enoughSnapshots = INTELLIGENCE_STATE.pendingRiskStateCount >= requiredSnapshots;
  const enoughTime = now - (INTELLIGENCE_STATE.lastRiskStateCommitAt || 0) >= requiredTime;

  if ((enoughSnapshots && enoughTime) || urgentRisk) {
    INTELLIGENCE_STATE.stableRiskState = candidateRiskState;
    INTELLIGENCE_STATE.pendingRiskState = null;
    INTELLIGENCE_STATE.pendingRiskStateCount = 0;
    INTELLIGENCE_STATE.lastRiskStateCommitAt = now;
    return candidateRiskState;
  }

  return currentStable;
}

function getRiskLevelRank(riskLevel) {
  const ranks = {
    "Low Risk": 0,
    "Low–Medium Risk": 1,
    "Medium Risk": 2,
    "Medium–High Risk": 3,
    "High Risk": 4,
  };

  return ranks[riskLevel] ?? 2;
}

function applyRiskLevelConfirmation(candidateRiskLevel, riskState, now = Date.now()) {
  if (!candidateRiskLevel) {
    return INTELLIGENCE_STATE.stableRiskLevel || "Medium Risk";
  }

  const currentStable =
    INTELLIGENCE_STATE.stableRiskLevel || candidateRiskLevel || "Medium Risk";

  if (!INTELLIGENCE_STATE.stableRiskLevel) {
    INTELLIGENCE_STATE.stableRiskLevel = candidateRiskLevel;
    INTELLIGENCE_STATE.lastRiskLevelCommitAt = now;
    INTELLIGENCE_STATE.lastRiskLevelEvaluationAt = now;
    return candidateRiskLevel;
  }

  if (candidateRiskLevel === currentStable) {
    INTELLIGENCE_STATE.pendingRiskLevel = null;
    INTELLIGENCE_STATE.pendingRiskLevelCount = 0;
    return currentStable;
  }

  if (now - (INTELLIGENCE_STATE.lastRiskLevelEvaluationAt || 0) < INTELLIGENCE_RISK_LEVEL_EVALUATION_MS) {
    return currentStable;
  }

  INTELLIGENCE_STATE.lastRiskLevelEvaluationAt = now;

  if (INTELLIGENCE_STATE.pendingRiskLevel === candidateRiskLevel) {
    INTELLIGENCE_STATE.pendingRiskLevelCount += 1;
  } else {
    INTELLIGENCE_STATE.pendingRiskLevel = candidateRiskLevel;
    INTELLIGENCE_STATE.pendingRiskLevelCount = 1;
  }

  const currentRank = getRiskLevelRank(currentStable);
  const candidateRank = getRiskLevelRank(candidateRiskLevel);
  const worsening = candidateRank > currentRank;
  const urgentRisk =
    candidateRiskLevel === "High Risk" ||
    riskState === "Late Pump Risk";

  const requiredSnapshots = worsening
    ? INTELLIGENCE_RISK_LEVEL_WORSENING_CONFIRMATION_SNAPSHOTS
    : INTELLIGENCE_RISK_LEVEL_CONFIRMATION_SNAPSHOTS;
  const requiredTime = worsening
    ? INTELLIGENCE_MIN_RISK_LEVEL_WORSENING_CHANGE_MS
    : INTELLIGENCE_MIN_RISK_LEVEL_CHANGE_MS;

  const enoughSnapshots =
    INTELLIGENCE_STATE.pendingRiskLevelCount >= requiredSnapshots;
  const enoughTime =
    now - (INTELLIGENCE_STATE.lastRiskLevelCommitAt || 0) >= requiredTime;

  if ((enoughSnapshots && enoughTime) || urgentRisk) {
    INTELLIGENCE_STATE.stableRiskLevel = candidateRiskLevel;
    INTELLIGENCE_STATE.pendingRiskLevel = null;
    INTELLIGENCE_STATE.pendingRiskLevelCount = 0;
    INTELLIGENCE_STATE.lastRiskLevelCommitAt = now;
    return candidateRiskLevel;
  }

  return currentStable;
}

function getEarlyRiskRank(label) {
  const ranks = {
    "Risk Stable": 0,
    "Risk Rising": 1,
    "Risk Active": 2,
  };

  return ranks[label] ?? 0;
}

function getEarlyRiskByLabel(label) {
  if (label === "Risk Active") {
    return {
      label: "Risk Active",
      strength: "High",
      note: "Multiple inputs now suggest that market risk is no longer only theoretical. The environment is becoming less supportive and downside sensitivity is more relevant.",
    };
  }

  if (label === "Risk Rising") {
    return {
      label: "Risk Rising",
      strength: "Medium",
      note: "Some early signs of structural weakening are appearing. This is not a full breakdown signal, but it does suggest that risk is starting to build beneath the surface.",
    };
  }

  return {
    label: "Risk Stable",
    strength: "Low",
    note: "The environment does not currently show strong early deterioration signals. Risk still exists, but the broader structure is not flashing a clear warning yet.",
  };
}

function applyEarlyRiskConfirmation(candidateEarlyRisk, riskLevel, now = Date.now()) {
  const candidateLabel = candidateEarlyRisk?.label || "Risk Stable";
  const currentStable = INTELLIGENCE_STATE.stableEarlyRiskLabel || candidateLabel;

  if (!INTELLIGENCE_STATE.stableEarlyRiskLabel) {
    INTELLIGENCE_STATE.stableEarlyRiskLabel = candidateLabel;
    INTELLIGENCE_STATE.lastEarlyRiskCommitAt = now;
    INTELLIGENCE_STATE.lastEarlyRiskEvaluationAt = now;
    return candidateEarlyRisk || getEarlyRiskByLabel(candidateLabel);
  }

  if (candidateLabel === currentStable) {
    INTELLIGENCE_STATE.pendingEarlyRiskLabel = null;
    INTELLIGENCE_STATE.pendingEarlyRiskCount = 0;
    return candidateEarlyRisk || getEarlyRiskByLabel(currentStable);
  }

  if (now - (INTELLIGENCE_STATE.lastEarlyRiskEvaluationAt || 0) < INTELLIGENCE_EARLY_RISK_EVALUATION_MS) {
    return getEarlyRiskByLabel(currentStable);
  }

  INTELLIGENCE_STATE.lastEarlyRiskEvaluationAt = now;

  if (INTELLIGENCE_STATE.pendingEarlyRiskLabel === candidateLabel) {
    INTELLIGENCE_STATE.pendingEarlyRiskCount += 1;
  } else {
    INTELLIGENCE_STATE.pendingEarlyRiskLabel = candidateLabel;
    INTELLIGENCE_STATE.pendingEarlyRiskCount = 1;
  }

  const currentRank = getEarlyRiskRank(currentStable);
  const candidateRank = getEarlyRiskRank(candidateLabel);
  const worsening = candidateRank > currentRank;
  const urgentRisk =
    candidateLabel === "Risk Active" &&
    (riskLevel === "High Risk" || riskLevel === "Medium–High Risk");

  const requiredSnapshots = worsening
    ? INTELLIGENCE_EARLY_RISK_WORSENING_CONFIRMATION_SNAPSHOTS
    : INTELLIGENCE_EARLY_RISK_CONFIRMATION_SNAPSHOTS;
  const requiredTime = worsening
    ? INTELLIGENCE_MIN_EARLY_RISK_WORSENING_CHANGE_MS
    : INTELLIGENCE_MIN_EARLY_RISK_CHANGE_MS;

  const enoughSnapshots =
    INTELLIGENCE_STATE.pendingEarlyRiskCount >= requiredSnapshots;
  const enoughTime =
    now - (INTELLIGENCE_STATE.lastEarlyRiskCommitAt || 0) >= requiredTime;

  if ((enoughSnapshots && enoughTime) || urgentRisk) {
    INTELLIGENCE_STATE.stableEarlyRiskLabel = candidateLabel;
    INTELLIGENCE_STATE.pendingEarlyRiskLabel = null;
    INTELLIGENCE_STATE.pendingEarlyRiskCount = 0;
    INTELLIGENCE_STATE.lastEarlyRiskCommitAt = now;
    return candidateEarlyRisk || getEarlyRiskByLabel(candidateLabel);
  }

  return getEarlyRiskByLabel(currentStable);
}

function getDashboardSignalRank(signal) {
  const ranks = {
    "Risk-Off": 0,
    Caution: 1,
    Constructive: 2,
    Buy: 3,
    "Strong Buy": 4,
  };

  return ranks[signal] ?? 1;
}

function getDashboardSignalByRank(rank) {
  if (rank <= 0) return "Risk-Off";
  if (rank === 1) return "Caution";
  if (rank === 2) return "Constructive";
  if (rank === 3) return "Buy";
  return "Strong Buy";
}

function applyDashboardSignalConfirmation(candidateSignal, now = Date.now()) {
  if (!candidateSignal) {
    return INTELLIGENCE_STATE.stableDashboardSignal || "Caution";
  }

  const currentStable = INTELLIGENCE_STATE.stableDashboardSignal || candidateSignal;

  if (!INTELLIGENCE_STATE.stableDashboardSignal) {
    INTELLIGENCE_STATE.stableDashboardSignal = candidateSignal;
    INTELLIGENCE_STATE.lastDashboardSignalCommitAt = now;
    INTELLIGENCE_STATE.lastDashboardSignalEvaluationAt = now;
    return candidateSignal;
  }

  const currentRank = getDashboardSignalRank(currentStable);
  const candidateRank = getDashboardSignalRank(candidateSignal);

  // Risk deterioration is allowed immediately. Improvements must be confirmed.
  if (candidateRank < currentRank) {
    INTELLIGENCE_STATE.stableDashboardSignal = candidateSignal;
    INTELLIGENCE_STATE.pendingDashboardSignal = null;
    INTELLIGENCE_STATE.pendingDashboardSignalCount = 0;
    INTELLIGENCE_STATE.lastDashboardSignalCommitAt = now;
    INTELLIGENCE_STATE.lastDashboardSignalEvaluationAt = now;
    return candidateSignal;
  }

  if (candidateRank === currentRank) {
    INTELLIGENCE_STATE.pendingDashboardSignal = null;
    INTELLIGENCE_STATE.pendingDashboardSignalCount = 0;
    return currentStable;
  }

  if (now - (INTELLIGENCE_STATE.lastDashboardSignalEvaluationAt || 0) < DASHBOARD_SIGNAL_EVALUATION_MS) {
    return currentStable;
  }

  INTELLIGENCE_STATE.lastDashboardSignalEvaluationAt = now;

  if (INTELLIGENCE_STATE.pendingDashboardSignal === candidateSignal) {
    INTELLIGENCE_STATE.pendingDashboardSignalCount += 1;
  } else {
    INTELLIGENCE_STATE.pendingDashboardSignal = candidateSignal;
    INTELLIGENCE_STATE.pendingDashboardSignalCount = 1;
  }

  const enoughSnapshots =
    INTELLIGENCE_STATE.pendingDashboardSignalCount >= DASHBOARD_SIGNAL_CONFIRMATION_SNAPSHOTS;
  const enoughTime =
    now - (INTELLIGENCE_STATE.lastDashboardSignalCommitAt || 0) >= DASHBOARD_MIN_SIGNAL_CHANGE_MS;

  if (enoughSnapshots && enoughTime) {
    const nextRank = Math.min(currentRank + 1, candidateRank);
    const nextSignal = getDashboardSignalByRank(nextRank);

    INTELLIGENCE_STATE.stableDashboardSignal = nextSignal;
    INTELLIGENCE_STATE.pendingDashboardSignal = null;
    INTELLIGENCE_STATE.pendingDashboardSignalCount = 0;
    INTELLIGENCE_STATE.lastDashboardSignalCommitAt = now;
    return nextSignal;
  }

  return currentStable;
}


function getDashboardTrendRank(trend) {
  const ranks = {
    Bearish: 0,
    Weakening: 1,
    Range: 2,
    Recovery: 3,
    Bullish: 4,
  };

  return ranks[trend] ?? 2;
}

function getDashboardTrendByRank(rank) {
  if (rank <= 0) return "Bearish";
  if (rank === 1) return "Weakening";
  if (rank === 2) return "Range";
  if (rank === 3) return "Recovery";
  return "Bullish";
}

function applyDashboardTrendConfirmation(candidateTrend, now = Date.now()) {
  if (!candidateTrend) {
    return INTELLIGENCE_STATE.stableDashboardTrend || "Range";
  }

  const currentStable = INTELLIGENCE_STATE.stableDashboardTrend || candidateTrend;

  if (!INTELLIGENCE_STATE.stableDashboardTrend) {
    INTELLIGENCE_STATE.stableDashboardTrend = candidateTrend;
    INTELLIGENCE_STATE.lastDashboardTrendCommitAt = now;
    INTELLIGENCE_STATE.lastDashboardTrendEvaluationAt = now;
    return candidateTrend;
  }

  const currentRank = getDashboardTrendRank(currentStable);
  const candidateRank = getDashboardTrendRank(candidateTrend);

  // Risk deterioration is allowed immediately. Improvements need confirmation.
  if (candidateRank < currentRank) {
    INTELLIGENCE_STATE.stableDashboardTrend = candidateTrend;
    INTELLIGENCE_STATE.pendingDashboardTrend = null;
    INTELLIGENCE_STATE.pendingDashboardTrendCount = 0;
    INTELLIGENCE_STATE.lastDashboardTrendCommitAt = now;
    INTELLIGENCE_STATE.lastDashboardTrendEvaluationAt = now;
    return candidateTrend;
  }

  if (candidateRank === currentRank) {
    INTELLIGENCE_STATE.pendingDashboardTrend = null;
    INTELLIGENCE_STATE.pendingDashboardTrendCount = 0;
    return currentStable;
  }

  if (now - (INTELLIGENCE_STATE.lastDashboardTrendEvaluationAt || 0) < DASHBOARD_TREND_EVALUATION_MS) {
    return currentStable;
  }

  INTELLIGENCE_STATE.lastDashboardTrendEvaluationAt = now;

  if (INTELLIGENCE_STATE.pendingDashboardTrend === candidateTrend) {
    INTELLIGENCE_STATE.pendingDashboardTrendCount += 1;
  } else {
    INTELLIGENCE_STATE.pendingDashboardTrend = candidateTrend;
    INTELLIGENCE_STATE.pendingDashboardTrendCount = 1;
  }

  const enoughSnapshots =
    INTELLIGENCE_STATE.pendingDashboardTrendCount >= DASHBOARD_TREND_CONFIRMATION_SNAPSHOTS;
  const enoughTime =
    now - (INTELLIGENCE_STATE.lastDashboardTrendCommitAt || 0) >= DASHBOARD_MIN_TREND_CHANGE_MS;

  if (enoughSnapshots && enoughTime) {
    // Move only one step per confirmation window: Range -> Recovery -> Bullish, not Range -> Bullish.
    const nextRank = Math.min(currentRank + 1, candidateRank);
    const nextTrend = getDashboardTrendByRank(nextRank);

    INTELLIGENCE_STATE.stableDashboardTrend = nextTrend;
    INTELLIGENCE_STATE.pendingDashboardTrend = null;
    INTELLIGENCE_STATE.pendingDashboardTrendCount = 0;
    INTELLIGENCE_STATE.lastDashboardTrendCommitAt = now;
    return nextTrend;
  }

  return currentStable;
}

function getMediumTermRegimeRank(regime) {
  const ranks = {
    "Distribution Phase": 0,
    "Transition Phase": 1,
    "Accumulation Phase": 2,
    "Re-Accumulation": 3,
  };

  return ranks[regime] ?? 1;
}

function getMediumTermRegimeByRank(rank) {
  if (rank <= 0) return "Distribution Phase";
  if (rank === 1) return "Transition Phase";
  if (rank === 2) return "Accumulation Phase";
  return "Re-Accumulation";
}

function applyMediumTermRegimeConfirmation(candidateRegime, now = Date.now()) {
  if (!candidateRegime) {
    return INTELLIGENCE_STATE.stableMediumTermRegime || "Transition Phase";
  }

  const currentStable = INTELLIGENCE_STATE.stableMediumTermRegime || candidateRegime;

  if (!INTELLIGENCE_STATE.stableMediumTermRegime) {
    INTELLIGENCE_STATE.stableMediumTermRegime = candidateRegime;
    INTELLIGENCE_STATE.lastMediumTermRegimeCommitAt = now;
    INTELLIGENCE_STATE.lastMediumTermRegimeEvaluationAt = now;
    return candidateRegime;
  }

  const currentRank = getMediumTermRegimeRank(currentStable);
  const candidateRank = getMediumTermRegimeRank(candidateRegime);

  // Deterioration can update immediately, one step at a time.
  // Improvement from Distribution must be earned by time, not one slightly better flow snapshot.
  if (candidateRank < currentRank) {
    const nextRank = Math.max(currentRank - 1, candidateRank);
    const nextRegime = getMediumTermRegimeByRank(nextRank);

    INTELLIGENCE_STATE.stableMediumTermRegime = nextRegime;
    INTELLIGENCE_STATE.pendingMediumTermRegime = null;
    INTELLIGENCE_STATE.pendingMediumTermRegimeCount = 0;
    INTELLIGENCE_STATE.lastMediumTermRegimeCommitAt = now;
    INTELLIGENCE_STATE.lastMediumTermRegimeEvaluationAt = now;
    return nextRegime;
  }

  if (candidateRank === currentRank) {
    INTELLIGENCE_STATE.pendingMediumTermRegime = null;
    INTELLIGENCE_STATE.pendingMediumTermRegimeCount = 0;
    return currentStable;
  }

  if (now - (INTELLIGENCE_STATE.lastMediumTermRegimeEvaluationAt || 0) < MEDIUM_TERM_REGIME_EVALUATION_MS) {
    return currentStable;
  }

  INTELLIGENCE_STATE.lastMediumTermRegimeEvaluationAt = now;

  if (INTELLIGENCE_STATE.pendingMediumTermRegime === candidateRegime) {
    INTELLIGENCE_STATE.pendingMediumTermRegimeCount += 1;
  } else {
    INTELLIGENCE_STATE.pendingMediumTermRegime = candidateRegime;
    INTELLIGENCE_STATE.pendingMediumTermRegimeCount = 1;
  }

  const improvingFromDistribution = currentStable === "Distribution Phase" && candidateRank > currentRank;
  const requiredSnapshots = improvingFromDistribution ? 12 : MEDIUM_TERM_REGIME_CONFIRMATION_SNAPSHOTS;
  const requiredTime = improvingFromDistribution ? 3 * 60 * 60 * 1000 : MEDIUM_TERM_MIN_REGIME_CHANGE_MS;

  const enoughSnapshots =
    INTELLIGENCE_STATE.pendingMediumTermRegimeCount >= requiredSnapshots;
  const enoughTime =
    now - (INTELLIGENCE_STATE.lastMediumTermRegimeCommitAt || 0) >= requiredTime;

  if (enoughSnapshots && enoughTime) {
    const nextRank = Math.min(currentRank + 1, candidateRank);
    const nextRegime = getMediumTermRegimeByRank(nextRank);

    INTELLIGENCE_STATE.stableMediumTermRegime = nextRegime;
    INTELLIGENCE_STATE.pendingMediumTermRegime = null;
    INTELLIGENCE_STATE.pendingMediumTermRegimeCount = 0;
    INTELLIGENCE_STATE.lastMediumTermRegimeCommitAt = now;
    return nextRegime;
  }

  return currentStable;
}

function calculateBiasConfidenceTarget({
  stableBias,
  flowScore,
  whaleScore,
  institutionalScore,
  investorAttractiveness,
  pendingBias,
}) {
  const mappedLabel = intelMapBiasLabel(stableBias);
  const combinedAbsScore =
    Math.abs(flowScore) * 0.4 +
    Math.abs(whaleScore) * 0.35 +
    Math.abs(institutionalScore) * 0.25;
  const positiveVotes = [flowScore, whaleScore, institutionalScore].filter((score) => score > 0).length;
  const negativeVotes = [flowScore, whaleScore, institutionalScore].filter((score) => score < 0).length;
  const alignedVotes = Math.max(positiveVotes, negativeVotes);
  const mixedPenalty = positiveVotes > 0 && negativeVotes > 0 ? 7 : 0;

  let confidence = Math.round(
    48 +
      Math.min(22, combinedAbsScore * 0.75) +
      Math.min(8, Math.max(0, investorAttractiveness - 5) * 1.5) +
      alignedVotes * 3 -
      mixedPenalty
  );

  if (mappedLabel === "Neutral Bias") {
    confidence = Math.round(confidence * 0.9);
  }

  if (pendingBias && pendingBias !== stableBias) {
    confidence -= 5;
  }

  return clamp(confidence, 42, 88);
}

function updateStableBiasConfidence(targetConfidence, now = Date.now()) {
  if (!Number.isFinite(targetConfidence)) {
    return INTELLIGENCE_STATE.stableBiasConfidence;
  }

  if (!Number.isFinite(INTELLIGENCE_STATE.stableBiasConfidence)) {
    INTELLIGENCE_STATE.stableBiasConfidence = clamp(Math.round(targetConfidence), 42, 88);
    INTELLIGENCE_STATE.lastBiasConfidenceCommitAt = now;
    return INTELLIGENCE_STATE.stableBiasConfidence;
  }

  if (!INTELLIGENCE_STATE.lastBiasConfidenceCommitAt) {
    INTELLIGENCE_STATE.lastBiasConfidenceCommitAt = now;
    return INTELLIGENCE_STATE.stableBiasConfidence;
  }

  if (now - INTELLIGENCE_STATE.lastBiasConfidenceCommitAt < INTELLIGENCE_BIAS_CONFIDENCE_UPDATE_MS) {
    return INTELLIGENCE_STATE.stableBiasConfidence;
  }

  const previous = INTELLIGENCE_STATE.stableBiasConfidence;
  const limitedMove = clamp(
    targetConfidence - previous,
    -INTELLIGENCE_BIAS_CONFIDENCE_MAX_STEP,
    INTELLIGENCE_BIAS_CONFIDENCE_MAX_STEP
  );
  const next = clamp(Math.round(previous + limitedMove), 42, 88);

  INTELLIGENCE_STATE.stableBiasConfidence = next;
  INTELLIGENCE_STATE.lastBiasConfidenceCommitAt = now;
  return next;
}

function readPersistentInvestorAttractiveness() {
  try {
    if (!ATTRACTIVENESS_CACHE_FILE || !fs.existsSync(ATTRACTIVENESS_CACHE_FILE)) return null;

    const parsed = JSON.parse(fs.readFileSync(ATTRACTIVENESS_CACHE_FILE, "utf8"));
    const value = Number(parsed?.value);
    const savedAt = Number(parsed?.savedAt);

    if (!Number.isFinite(value) || value < 1 || value > 10) return null;
    if (Number.isFinite(savedAt) && Date.now() - savedAt > INTELLIGENCE_ATTRACTIVENESS_CACHE_TTL) return null;

    return Number(value.toFixed(1));
  } catch (error) {
    console.warn("Failed to read persistent attractiveness cache:", error.message);
    return null;
  }
}

function writePersistentInvestorAttractiveness(value) {
  try {
    if (!ATTRACTIVENESS_CACHE_FILE) return;

    const normalized = Number(value);
    if (!Number.isFinite(normalized) || normalized < 1 || normalized > 10) return;

    fs.mkdirSync(path.dirname(ATTRACTIVENESS_CACHE_FILE), { recursive: true });
    fs.writeFileSync(
      ATTRACTIVENESS_CACHE_FILE,
      JSON.stringify({ value: Number(normalized.toFixed(1)), savedAt: Date.now() }),
      "utf8"
    );
  } catch (error) {
    console.warn("Failed to write persistent attractiveness cache:", error.message);
  }
}

function getCachedInvestorAttractiveness() {
  const cached = getCache("last_good_investor_attractiveness", true);
  const value = Number(cached);

  if (Number.isFinite(value) && value >= 1 && value <= 10) {
    return Number(value.toFixed(1));
  }

  const persistent = readPersistentInvestorAttractiveness();

  if (Number.isFinite(persistent)) {
    setCache("last_good_investor_attractiveness", persistent, INTELLIGENCE_ATTRACTIVENESS_CACHE_TTL);
    return persistent;
  }

  return null;
}

function setCachedInvestorAttractiveness(value) {
  const normalized = Number(value);
  if (!Number.isFinite(normalized) || normalized < 1 || normalized > 10) return;

  const rounded = Number(normalized.toFixed(1));
  setCache("last_good_investor_attractiveness", rounded, INTELLIGENCE_ATTRACTIVENESS_CACHE_TTL);
  writePersistentInvestorAttractiveness(rounded);
}

function updateStableInvestorAttractiveness(rawScore, now = Date.now()) {
  const cached = getCachedInvestorAttractiveness();

  if (!Number.isFinite(rawScore)) {
    return Number.isFinite(INTELLIGENCE_STATE.stableAttractiveness)
      ? INTELLIGENCE_STATE.stableAttractiveness
      : cached ?? 5;
  }

  const raw = clamp(Number(rawScore.toFixed(1)), 1, 10);

  if (!Number.isFinite(INTELLIGENCE_STATE.stableAttractiveness) || INTELLIGENCE_STATE.stableAttractiveness <= 0) {
    let initial = Number.isFinite(cached) ? cached : raw;

    // Avoid booting from a stale over-hot cache after a deploy. Keep smoothing,
    // but do not let an old 7-8 reading survive if the current raw setup is lower.
    if (Number.isFinite(cached) && cached > raw + 0.6) {
      initial = raw + 0.3;
    } else if (Number.isFinite(cached) && cached < raw - 0.8) {
      initial = raw - 0.3;
    }

    INTELLIGENCE_STATE.stableAttractiveness = clamp(Number(initial.toFixed(1)), 1, 10);
    INTELLIGENCE_STATE.lastAttractivenessCommitAt = now;
    setCachedInvestorAttractiveness(INTELLIGENCE_STATE.stableAttractiveness);
    return INTELLIGENCE_STATE.stableAttractiveness;
  }

  if (!INTELLIGENCE_STATE.lastAttractivenessCommitAt) {
    INTELLIGENCE_STATE.lastAttractivenessCommitAt = now;
    setCachedInvestorAttractiveness(INTELLIGENCE_STATE.stableAttractiveness);
    return INTELLIGENCE_STATE.stableAttractiveness;
  }

  if (now - INTELLIGENCE_STATE.lastAttractivenessCommitAt < INTELLIGENCE_ATTRACTIVENESS_UPDATE_MS) {
    setCachedInvestorAttractiveness(INTELLIGENCE_STATE.stableAttractiveness);
    return INTELLIGENCE_STATE.stableAttractiveness;
  }

  const previous = INTELLIGENCE_STATE.stableAttractiveness;
  const smoothed = previous + (raw - previous) * INTELLIGENCE_ATTRACTIVENESS_ALPHA;
  const limitedMove = clamp(
    smoothed - previous,
    -INTELLIGENCE_ATTRACTIVENESS_MAX_STEP,
    INTELLIGENCE_ATTRACTIVENESS_MAX_STEP
  );
  const next = clamp(previous + limitedMove, 1, 10);

  INTELLIGENCE_STATE.stableAttractiveness = Number(next.toFixed(1));
  INTELLIGENCE_STATE.lastAttractivenessCommitAt = now;
  setCachedInvestorAttractiveness(INTELLIGENCE_STATE.stableAttractiveness);
  return INTELLIGENCE_STATE.stableAttractiveness;
}

function calculateInvestorAttractiveness({
  price,
  change24h,
  deepValueUpper,
  accumulationUpper,
  fairValueUpper,
  premiumUpper,
  flowScore,
  whaleScore,
  institutionalScore,
  antiFomoActive = false,
  ma200w = null,
}) {
  let score = 5;

  const combinedFlow = average([flowScore, whaleScore, institutionalScore]);
  const confirmedParticipation = Number.isFinite(combinedFlow) ? combinedFlow : 0;
  const priceToDeepValue =
    Number.isFinite(price) && Number.isFinite(deepValueUpper) && deepValueUpper > 0
      ? price / deepValueUpper
      : null;

  const inDeepValue = Number.isFinite(price) && Number.isFinite(deepValueUpper) && price <= deepValueUpper;
  const inAccumulationValue =
    Number.isFinite(price) &&
    Number.isFinite(accumulationUpper) &&
    price <= accumulationUpper &&
    !inDeepValue;

  // Investor-first valuation layer. A sell-off inside value should become more
  // attractive for long-term investors, while still requiring participation
  // quality before it can reach the highest scores.
  if (inDeepValue) {
    score += 1.25;

    if (Number.isFinite(priceToDeepValue) && priceToDeepValue <= 0.92) {
      score += 0.3;
    }

    if (Number.isFinite(priceToDeepValue) && priceToDeepValue <= 0.85) {
      score += 0.4;
    }
  } else if (inAccumulationValue) {
    score += 0.85;
  } else if (price <= fairValueUpper) {
    score += 0.0;
  } else if (price >= premiumUpper) {
    score -= 1.8;
  } else {
    score -= 0.6;
  }

  if (Number.isFinite(ma200w) && ma200w > 0 && Number.isFinite(price)) {
    if (price <= ma200w * 0.95) {
      score += 0.65;
    } else if (price <= ma200w * 1.05) {
      score += 0.35;
    }
  }

  // Participation confirms value, but negative short-term flow should not fully
  // erase long-term value inside accumulation/deep-value zones.
  let participationBoost = clamp(confirmedParticipation / 60, -1.2, 1.2);

  if (inDeepValue) {
    participationBoost = clamp(participationBoost, -0.25, 1.2);
  } else if (inAccumulationValue) {
    participationBoost = clamp(participationBoost, -0.45, 0.75);
  }

  score += antiFomoActive && participationBoost > 0 ? participationBoost * 0.5 : participationBoost;

  if (inDeepValue && confirmedParticipation >= 35 && !antiFomoActive) {
    score += 0.35;
  }

  if (inAccumulationValue && confirmedParticipation >= 32 && !antiFomoActive) {
    score += 0.10;
  }

  const ch24 = Number(change24h);
  const downsideCapitulationInValue =
    Number.isFinite(ch24) &&
    ch24 <= -2.8 &&
    (inDeepValue || inAccumulationValue);

  if (downsideCapitulationInValue && !antiFomoActive) {
    score += inDeepValue ? 0.30 : 0.10;
  }

  const impulseWithoutValue =
    Number.isFinite(ch24) &&
    ch24 >= 2.2 &&
    price > accumulationUpper &&
    price > deepValueUpper;

  const cheapButUnconfirmed =
    price <= accumulationUpper &&
    confirmedParticipation < 20;

  const cheapAndMomentumWeak =
    price <= accumulationUpper &&
    Number.isFinite(ch24) &&
    ch24 <= 0.8 &&
    confirmedParticipation < 25;

  if (antiFomoActive) score -= 0.4;
  if (impulseWithoutValue) score -= 0.2;
  if (cheapButUnconfirmed) score -= inDeepValue ? 0.1 : 0.2;
  if (cheapAndMomentumWeak) score -= inDeepValue ? 0.05 : 0.1;

  return clamp(score, 1, 10);
}

const DASHBOARD_TTL = 30 * 1000;
const MARKET_DATA_TTL = 30 * 1000;
const ORDER_FLOW_TTL = 30 * 1000;
const MARKET_ADVANCED_TTL = 60 * 1000;
const INTELLIGENCE_TTL = 60 * 1000;

const BINANCE_TICKER_TTL = 30 * 1000;
const BINANCE_KLINES_1D_TTL = 2 * 60 * 1000;
const BINANCE_KLINES_4H_TTL = 2 * 60 * 1000;
const BINANCE_KLINES_1W_TTL = 10 * 60 * 1000;
const BINANCE_TRADES_TTL = 2 * 60 * 1000;

const SCENARIO_4H_WINDOW = 12;
const SCENARIO_4H_MIN_CANDLES = 12;
const SCENARIO_MAX_PROBABILITY_SHIFT = 6;

const COINGECKO_TTL = 3 * 60 * 60 * 1000;
const FEAR_GREED_TTL = 60 * 60 * 1000;

const INTELLIGENCE_BIAS_CONFIRMATION_SNAPSHOTS = 3;
const INTELLIGENCE_BIAS_EVALUATION_MS = 5 * 60 * 1000;
const INTELLIGENCE_MIN_BIAS_CHANGE_MS = 10 * 60 * 1000;
const INTELLIGENCE_BIAS_CONFIDENCE_UPDATE_MS = 5 * 60 * 1000;
const INTELLIGENCE_BIAS_CONFIDENCE_MAX_STEP = 5;
const INTELLIGENCE_ATTRACTIVENESS_UPDATE_MS = 5 * 60 * 1000;
const INTELLIGENCE_ATTRACTIVENESS_ALPHA = 0.18;
const INTELLIGENCE_ATTRACTIVENESS_MAX_STEP = 0.3;
const INTELLIGENCE_ATTRACTIVENESS_CACHE_TTL = 24 * 60 * 60 * 1000;

const INTELLIGENCE_RISK_CONFIRMATION_SNAPSHOTS = 3;
const INTELLIGENCE_RISK_WORSENING_CONFIRMATION_SNAPSHOTS = 2;
const INTELLIGENCE_RISK_EVALUATION_MS = 2 * 60 * 1000;
const INTELLIGENCE_MIN_RISK_CHANGE_MS = 10 * 60 * 1000;
const INTELLIGENCE_MIN_RISK_WORSENING_CHANGE_MS = 5 * 60 * 1000;

const INTELLIGENCE_RISK_LEVEL_CONFIRMATION_SNAPSHOTS = 3;
const INTELLIGENCE_RISK_LEVEL_WORSENING_CONFIRMATION_SNAPSHOTS = 2;
const INTELLIGENCE_RISK_LEVEL_EVALUATION_MS = 2 * 60 * 1000;
const INTELLIGENCE_MIN_RISK_LEVEL_CHANGE_MS = 10 * 60 * 1000;
const INTELLIGENCE_MIN_RISK_LEVEL_WORSENING_CHANGE_MS = 5 * 60 * 1000;

const INTELLIGENCE_EARLY_RISK_CONFIRMATION_SNAPSHOTS = 3;
const INTELLIGENCE_EARLY_RISK_WORSENING_CONFIRMATION_SNAPSHOTS = 2;
const INTELLIGENCE_EARLY_RISK_EVALUATION_MS = 2 * 60 * 1000;
const INTELLIGENCE_MIN_EARLY_RISK_CHANGE_MS = 10 * 60 * 1000;
const INTELLIGENCE_MIN_EARLY_RISK_WORSENING_CHANGE_MS = 5 * 60 * 1000;

const DASHBOARD_SIGNAL_CONFIRMATION_SNAPSHOTS = 2;
const DASHBOARD_SIGNAL_EVALUATION_MS = 2 * 60 * 1000;
const DASHBOARD_MIN_SIGNAL_CHANGE_MS = 5 * 60 * 1000;

const DASHBOARD_TREND_CONFIRMATION_SNAPSHOTS = 3;
const DASHBOARD_TREND_EVALUATION_MS = 2 * 60 * 1000;
const DASHBOARD_MIN_TREND_CHANGE_MS = 10 * 60 * 1000;

const MEDIUM_TERM_REGIME_CONFIRMATION_SNAPSHOTS = 3;
const MEDIUM_TERM_REGIME_EVALUATION_MS = 10 * 60 * 1000;
const MEDIUM_TERM_MIN_REGIME_CHANGE_MS = 30 * 60 * 1000;


// Wyckoff is a faster timing/context layer than the macro cycle, but it should
// not flip on one borderline snapshot. Strong evidence can still confirm faster.
const WYCKOFF_CONFIRMATION_SNAPSHOTS = 3;
const WYCKOFF_DIRECT_OPPOSITE_CONFIRMATION_SNAPSHOTS = 4;
const WYCKOFF_LOW_GAP_CONFIRMATION_SNAPSHOTS = 4;
const WYCKOFF_EVALUATION_MS = 2 * 60 * 1000;
const WYCKOFF_MIN_PHASE_CHANGE_MS = 5 * 60 * 1000;
const WYCKOFF_LOW_GAP_THRESHOLD = 1.0;
const WYCKOFF_STRONG_GAP_THRESHOLD = 2.2;

// Market Phase confirmation / hysteresis. The cycle layer is macro by design,
// so it should not flip because two phase scores trade places by a few tenths.
// A decisive structural change can still confirm faster, but never instantly.
const MARKET_CYCLE_CONFIRMATION_SNAPSHOTS = 3;
const MARKET_CYCLE_LOW_GAP_CONFIRMATION_SNAPSHOTS = 5;
const MARKET_CYCLE_BOUNDARY_CONFIRMATION_SNAPSHOTS = 4;
const MARKET_CYCLE_EVALUATION_MS = 5 * 60 * 1000;
const MARKET_CYCLE_MIN_PHASE_CHANGE_MS = 15 * 60 * 1000;
const MARKET_CYCLE_BOUNDARY_MIN_CHANGE_MS = 20 * 60 * 1000;
const MARKET_CYCLE_LOW_GAP_MIN_CHANGE_MS = 30 * 60 * 1000;
const MARKET_CYCLE_MIN_SWITCH_GAP = 0.5;
const MARKET_CYCLE_LOW_GAP_THRESHOLD = 1.5;
const MARKET_CYCLE_STRONG_GAP_THRESHOLD = 3.2;
const MARKET_CYCLE_STATE_CACHE_TTL = 7 * 24 * 60 * 60 * 1000;
const MARKET_CYCLE_STATE_SCHEMA_VERSION = 2;
// Persist the confirmed phase frequently enough that a normal deploy/restart
// cannot lose the latest macro read simply because the last hourly write has
// not happened yet. This does not change the phase formulas or DCA logic.
const MARKET_CYCLE_STATE_PERSIST_INTERVAL_MS = 5 * 60 * 1000;
const VALID_MARKET_CYCLE_PHASES = new Set([
  "Peak",
  "First Sell-Off",
  "Consolidation",
  "Second Sell-Off",
  "Macro Bottom",
]);

function isSensitiveMarketCycleBoundary(fromPhase, toPhase) {
  return (
    (fromPhase === "Consolidation" && toPhase === "Second Sell-Off") ||
    (fromPhase === "Second Sell-Off" && toPhase === "Consolidation") ||
    // First and Second Sell-Off are adjacent macro interpretations. A
    // borderline score should not move between them on one refresh, and a
    // restart should not make that boundary look more decisive than it is.
    (fromPhase === "First Sell-Off" && toPhase === "Second Sell-Off") ||
    (fromPhase === "Second Sell-Off" && toPhase === "First Sell-Off")
  );
}

function readPersistentMarketCycleState(now = Date.now()) {
  try {
    if (!MARKET_CYCLE_STATE_CACHE_FILE || !fs.existsSync(MARKET_CYCLE_STATE_CACHE_FILE)) {
      return null;
    }

    const parsed = JSON.parse(fs.readFileSync(MARKET_CYCLE_STATE_CACHE_FILE, "utf8"));
    if (Number(parsed?.version) !== MARKET_CYCLE_STATE_SCHEMA_VERSION) return null;
    const stablePhase = parsed?.stablePhase;
    const savedAt = Number(parsed?.savedAt);
    const lastCommitAt = Number(parsed?.lastCommitAt);
    const lastEvaluationAt = Number(parsed?.lastEvaluationAt);

    if (!VALID_MARKET_CYCLE_PHASES.has(stablePhase)) return null;
    if (!Number.isFinite(savedAt) || savedAt <= 0) return null;
    if (now - savedAt > MARKET_CYCLE_STATE_CACHE_TTL) return null;

    return {
      stablePhase,
      savedAt,
      lastCommitAt: Number.isFinite(lastCommitAt) && lastCommitAt > 0 ? lastCommitAt : savedAt,
      lastEvaluationAt:
        Number.isFinite(lastEvaluationAt) && lastEvaluationAt > 0
          ? Math.min(lastEvaluationAt, now)
          : 0,
    };
  } catch (error) {
    console.warn("Failed to read persistent market cycle state:", error.message);
    return null;
  }
}

function writePersistentMarketCycleState(now = Date.now(), force = false) {
  try {
    if (!MARKET_CYCLE_STATE_CACHE_FILE) return;
    if (!VALID_MARKET_CYCLE_PHASES.has(MARKET_CYCLE_STATE.stablePhase)) return;

    if (
      !force &&
      MARKET_CYCLE_STATE.lastPersistAt &&
      now - MARKET_CYCLE_STATE.lastPersistAt < MARKET_CYCLE_STATE_PERSIST_INTERVAL_MS
    ) {
      return;
    }

    fs.mkdirSync(path.dirname(MARKET_CYCLE_STATE_CACHE_FILE), { recursive: true });
    fs.writeFileSync(
      MARKET_CYCLE_STATE_CACHE_FILE,
      JSON.stringify({
        version: MARKET_CYCLE_STATE_SCHEMA_VERSION,
        stablePhase: MARKET_CYCLE_STATE.stablePhase,
        lastCommitAt: MARKET_CYCLE_STATE.lastCommitAt || now,
        lastEvaluationAt: MARKET_CYCLE_STATE.lastEvaluationAt || 0,
        savedAt: now,
      }),
      "utf8"
    );
    MARKET_CYCLE_STATE.lastPersistAt = now;
  } catch (error) {
    console.warn("Failed to persist market cycle state:", error.message);
  }
}

function hydrateMarketCycleState(now = Date.now()) {
  const persisted = readPersistentMarketCycleState(now);
  if (!persisted) return;

  MARKET_CYCLE_STATE.stablePhase = persisted.stablePhase;
  // Never carry a half-confirmed transition through a restart. A candidate must
  // prove itself again against the restored stable macro phase.
  MARKET_CYCLE_STATE.pendingPhase = null;
  MARKET_CYCLE_STATE.pendingPhaseCount = 0;
  MARKET_CYCLE_STATE.pendingSinceAt = 0;
  MARKET_CYCLE_STATE.lastEvaluationAt = persisted.lastEvaluationAt;
  MARKET_CYCLE_STATE.lastCommitAt = persisted.lastCommitAt;
  MARKET_CYCLE_STATE.lastPersistAt = persisted.savedAt;
}

function applyMarketCyclePhaseConfirmation(candidatePhase, switchGap, now = Date.now()) {
  if (!candidatePhase) {
    return MARKET_CYCLE_STATE.stablePhase || "Consolidation";
  }

  if (!MARKET_CYCLE_STATE.stablePhase) {
    MARKET_CYCLE_STATE.stablePhase = candidatePhase;
    MARKET_CYCLE_STATE.lastEvaluationAt = now;
    MARKET_CYCLE_STATE.lastCommitAt = now;
    writePersistentMarketCycleState(now, true);
    return candidatePhase;
  }

  const currentStable = MARKET_CYCLE_STATE.stablePhase;

  if (candidatePhase === currentStable) {
    MARKET_CYCLE_STATE.pendingPhase = null;
    MARKET_CYCLE_STATE.pendingPhaseCount = 0;
    MARKET_CYCLE_STATE.pendingSinceAt = 0;
    // Keep the persisted state fresh while a macro phase remains unchanged, so
    // a normal deploy/restart does not discard a valid long-lived phase.
    writePersistentMarketCycleState(now);
    return currentStable;
  }

  if (now - (MARKET_CYCLE_STATE.lastEvaluationAt || 0) < MARKET_CYCLE_EVALUATION_MS) {
    return currentStable;
  }

  MARKET_CYCLE_STATE.lastEvaluationAt = now;

  // Compare the candidate directly with the currently displayed stable phase.
  // A near-tie is unresolved structure, not a macro phase change.
  if (!Number.isFinite(switchGap) || switchGap < MARKET_CYCLE_MIN_SWITCH_GAP) {
    MARKET_CYCLE_STATE.pendingPhase = null;
    MARKET_CYCLE_STATE.pendingPhaseCount = 0;
    MARKET_CYCLE_STATE.pendingSinceAt = 0;
    writePersistentMarketCycleState(now);
    return currentStable;
  }

  if (MARKET_CYCLE_STATE.pendingPhase === candidatePhase) {
    MARKET_CYCLE_STATE.pendingPhaseCount += 1;
  } else {
    MARKET_CYCLE_STATE.pendingPhase = candidatePhase;
    MARKET_CYCLE_STATE.pendingPhaseCount = 1;
    MARKET_CYCLE_STATE.pendingSinceAt = now;
  }

  const sensitiveBoundary = isSensitiveMarketCycleBoundary(currentStable, candidatePhase);
  const lowGap = switchGap < MARKET_CYCLE_LOW_GAP_THRESHOLD;
  const strongGap = switchGap >= MARKET_CYCLE_STRONG_GAP_THRESHOLD;

  let requiredSnapshots = MARKET_CYCLE_CONFIRMATION_SNAPSHOTS;
  let requiredPendingTime = MARKET_CYCLE_MIN_PHASE_CHANGE_MS;

  if (sensitiveBoundary) {
    requiredSnapshots = Math.max(requiredSnapshots, MARKET_CYCLE_BOUNDARY_CONFIRMATION_SNAPSHOTS);
    requiredPendingTime = Math.max(requiredPendingTime, MARKET_CYCLE_BOUNDARY_MIN_CHANGE_MS);
  }

  if (lowGap) {
    requiredSnapshots = Math.max(requiredSnapshots, MARKET_CYCLE_LOW_GAP_CONFIRMATION_SNAPSHOTS);
    requiredPendingTime = Math.max(requiredPendingTime, MARKET_CYCLE_LOW_GAP_MIN_CHANGE_MS);
  }

  // A large lead may confirm sooner, but a sensitive Consolidation/Sell-Off
  // transition still needs several independent macro evaluations and time.
  if (strongGap) {
    requiredSnapshots = Math.max(sensitiveBoundary ? 3 : 2, requiredSnapshots - 1);
    requiredPendingTime = sensitiveBoundary ? 15 * 60 * 1000 : 10 * 60 * 1000;
  }

  const enoughSnapshots = MARKET_CYCLE_STATE.pendingPhaseCount >= requiredSnapshots;
  const enoughPendingTime =
    MARKET_CYCLE_STATE.pendingSinceAt > 0 &&
    now - MARKET_CYCLE_STATE.pendingSinceAt >= requiredPendingTime;
  const enoughCooldown =
    now - (MARKET_CYCLE_STATE.lastCommitAt || 0) >= MARKET_CYCLE_MIN_PHASE_CHANGE_MS;

  if (enoughSnapshots && enoughPendingTime && enoughCooldown) {
    MARKET_CYCLE_STATE.stablePhase = candidatePhase;
    MARKET_CYCLE_STATE.pendingPhase = null;
    MARKET_CYCLE_STATE.pendingPhaseCount = 0;
    MARKET_CYCLE_STATE.pendingSinceAt = 0;
    MARKET_CYCLE_STATE.lastCommitAt = now;
    writePersistentMarketCycleState(now, true);
    return candidatePhase;
  }

  writePersistentMarketCycleState(now);
  return currentStable;
}

// Restore only the last confirmed macro phase. Pending transitions are
// intentionally discarded so every restart starts from a known stable state.
hydrateMarketCycleState();

function isDirectOppositeWyckoffFlip(fromPhase, toPhase) {
  return (
    (fromPhase === "Distribution" && toPhase === "Markup") ||
    (fromPhase === "Markup" && toPhase === "Distribution") ||
    (fromPhase === "Accumulation" && toPhase === "Markdown") ||
    (fromPhase === "Markdown" && toPhase === "Accumulation")
  );
}

function applyWyckoffPhaseConfirmation(candidatePhase, scoreGap, now = Date.now()) {
  if (!candidatePhase) {
    return WYCKOFF_STATE.stablePhase || "Accumulation";
  }

  if (!WYCKOFF_STATE.stablePhase) {
    WYCKOFF_STATE.stablePhase = candidatePhase;
    WYCKOFF_STATE.lastEvaluationAt = now;
    WYCKOFF_STATE.lastCommitAt = now;
    return candidatePhase;
  }

  const currentStable = WYCKOFF_STATE.stablePhase;

  if (candidatePhase === currentStable) {
    WYCKOFF_STATE.pendingPhase = null;
    WYCKOFF_STATE.pendingPhaseCount = 0;
    return currentStable;
  }

  if (now - (WYCKOFF_STATE.lastEvaluationAt || 0) < WYCKOFF_EVALUATION_MS) {
    return currentStable;
  }

  WYCKOFF_STATE.lastEvaluationAt = now;

  if (WYCKOFF_STATE.pendingPhase === candidatePhase) {
    WYCKOFF_STATE.pendingPhaseCount += 1;
  } else {
    WYCKOFF_STATE.pendingPhase = candidatePhase;
    WYCKOFF_STATE.pendingPhaseCount = 1;
  }

  const directOpposite = isDirectOppositeWyckoffFlip(currentStable, candidatePhase);
  const lowGap = Number.isFinite(scoreGap) && scoreGap < WYCKOFF_LOW_GAP_THRESHOLD;
  const strongGap = Number.isFinite(scoreGap) && scoreGap >= WYCKOFF_STRONG_GAP_THRESHOLD;

  let requiredSnapshots = WYCKOFF_CONFIRMATION_SNAPSHOTS;
  if (directOpposite || lowGap) {
    requiredSnapshots = WYCKOFF_DIRECT_OPPOSITE_CONFIRMATION_SNAPSHOTS;
  }
  if (lowGap) {
    requiredSnapshots = Math.max(requiredSnapshots, WYCKOFF_LOW_GAP_CONFIRMATION_SNAPSHOTS);
  }

  // A genuinely decisive score gap may confirm one snapshot sooner, but never
  // instantly. This preserves responsiveness without allowing noisy flips.
  if (strongGap && !lowGap) {
    requiredSnapshots = Math.max(2, requiredSnapshots - 1);
  }

  const enoughSnapshots = WYCKOFF_STATE.pendingPhaseCount >= requiredSnapshots;
  const enoughTime =
    now - (WYCKOFF_STATE.lastCommitAt || 0) >= WYCKOFF_MIN_PHASE_CHANGE_MS;

  if (enoughSnapshots && enoughTime) {
    WYCKOFF_STATE.stablePhase = candidatePhase;
    WYCKOFF_STATE.pendingPhase = null;
    WYCKOFF_STATE.pendingPhaseCount = 0;
    WYCKOFF_STATE.lastCommitAt = now;
    return candidatePhase;
  }

  return currentStable;
}

const BTC_CIRCULATING_SUPPLY = 19_600_000;

function calculateBtcCapitalFlow24hUsd(ticker) {
  const currentPrice = number(ticker?.lastPrice);
  const changePct = number(ticker?.priceChangePercent);

  if (!Number.isFinite(currentPrice) || currentPrice <= 0 || !Number.isFinite(changePct) || changePct <= -99.9) {
    return null;
  }

  const previousPrice = currentPrice / (1 + changePct / 100);
  if (!Number.isFinite(previousPrice) || previousPrice <= 0) {
    return null;
  }

  const currentMarketCap = currentPrice * BTC_CIRCULATING_SUPPLY;
  const previousMarketCap = previousPrice * BTC_CIRCULATING_SUPPLY;

  return currentMarketCap - previousMarketCap;
}
function isExpoPushToken(token) {
  return (
    typeof token === "string" &&
    (token.startsWith("ExponentPushToken[") || token.startsWith("ExpoPushToken[")) &&
    token.endsWith("]")
  );
}

function getNextPushVariant(type) {
  const variants = PUSH_TEXTS[type] || [];
  if (!variants.length) {
    return ["Revelix Alert", "Check the app for an important market update."];
  }

  const previousIndex = PUSH_RUNTIME_STATE.lastVariantIndexByType[type] ?? -1;
  const nextIndex = variants.length === 1 ? 0 : (previousIndex + 1) % variants.length;
  PUSH_RUNTIME_STATE.lastVariantIndexByType[type] = nextIndex;

  return variants[nextIndex];
}

function getPushPriority(type) {
  const priorities = {
    signal_down: 100,
    risk: 90,
    phase_markdown: 85,
    phase_distribution: 80,
    fomo: 70,
    phase_accumulation: 60,
    signal_up: 55,
    phase_markup: 50,
    reminder: 5,
  };

  return priorities[type] ?? 10;
}

function selectHighestPriorityPushEvent(events = []) {
  const validEvents = events.filter((event) => event?.type);
  if (!validEvents.length) return null;

  return validEvents.sort((a, b) => getPushPriority(b.type) - getPushPriority(a.type))[0];
}

function pushStateSummary({
  currentSignal,
  currentRisk,
  currentAntiFomo,
  currentPhase,
  currentClarity,
  currentRiskState,
  currentRiskLevel,
}) {
  return {
    previousSignal: PUSH_RUNTIME_STATE.lastSignal,
    currentSignal,
    previousRisk: PUSH_RUNTIME_STATE.lastRisk,
    currentRisk,
    previousAntiFomo: PUSH_RUNTIME_STATE.lastAntiFomo,
    currentAntiFomo,
    previousPhase: PUSH_RUNTIME_STATE.lastPhase,
    currentPhase,
    previousClarity: PUSH_RUNTIME_STATE.lastClarity,
    currentClarity,
    previousRiskState: PUSH_RUNTIME_STATE.lastRiskState,
    currentRiskState,
    previousRiskLevel: PUSH_RUNTIME_STATE.lastRiskLevel,
    currentRiskLevel,
  };
}

async function getRegisteredTokens() {
  if (!supabase) return [];

  const { data, error } = await supabase
    .from("push_tokens")
    .select("id, token, last_sent_at, last_type")
    .not("token", "is", null);

  if (error) {
    console.error("Failed to load push tokens:", error);
    return [];
  }

  return Array.isArray(data) ? data.filter((row) => isExpoPushToken(row.token)) : [];
}

const PUSH_REMINDER_MIN_INTERVAL_MS = 36 * 60 * 60 * 1000;

function rowCanReceivePush(row, minIntervalMs = 0) {
  if (!row?.last_sent_at) return true;

  const lastSentAt = new Date(row.last_sent_at).getTime();
  if (!Number.isFinite(lastSentAt)) return true;

  // Hard guard: no more than one push per UTC day for the same token.
  const today = new Date().toISOString().slice(0, 10);
  const lastSentDay = new Date(lastSentAt).toISOString().slice(0, 10);
  if (lastSentDay === today) return false;

  if (Number.isFinite(minIntervalMs) && minIntervalMs > 0) {
    return Date.now() - lastSentAt >= minIntervalMs;
  }

  return true;
}

async function markTokenSent(rowId, type) {
  if (!supabase || !rowId) return;

  const { error } = await supabase
    .from("push_tokens")
    .update({
      last_sent_at: new Date().toISOString(),
      last_type: type,
    })
    .eq("id", rowId);

  if (error) {
    console.error("Failed to update push token send state:", error);
  }
}

async function removeTokenByRowId(rowId) {
  if (!supabase || !rowId) return;

  const { error } = await supabase
    .from("push_tokens")
    .delete()
    .eq("id", rowId);

  if (error) {
    console.error("Failed to remove token:", error);
  }
}

async function sendPushNotification(type, options = {}) {
  const rows = await getRegisteredTokens();
  if (!rows.length) {
    console.log("No registered push tokens");
    return false;
  }

  const minIntervalMs = Number(options.minIntervalMs || 0);
  const eligibleRows = rows.filter((row) => rowCanReceivePush(row, minIntervalMs));
  if (!eligibleRows.length) {
    console.log(
      minIntervalMs > 0
        ? "Push skipped: reminder cooldown active for all tokens"
        : "Push skipped: all tokens already received a push today"
    );
    return false;
  }

  const [title, body] = getNextPushVariant(type);

  // Expo Push API accepts at most 100 notifications in one request.
  // Send larger audiences in chunks while preserving the row-to-ticket mapping.
  const EXPO_PUSH_BATCH_SIZE = 100;
  let successfulSends = 0;

  try {
    for (let offset = 0; offset < eligibleRows.length; offset += EXPO_PUSH_BATCH_SIZE) {
      const batchRows = eligibleRows.slice(offset, offset + EXPO_PUSH_BATCH_SIZE);
      const messages = batchRows.map((row) => ({
        to: row.token,
        sound: "default",
        title,
        body,
      }));

      const response = await fetch("https://exp.host/--/api/v2/push/send", {
        method: "POST",
        headers: {
          Accept: "application/json",
          "Accept-Encoding": "gzip, deflate",
          "Content-Type": "application/json",
        },
        body: JSON.stringify(messages),
      });

      const result = await response.json().catch(() => null);

      console.log(
        `Push send batch ${Math.floor(offset / EXPO_PUSH_BATCH_SIZE) + 1} ` +
        `(${batchRows.length} token(s)):`,
        JSON.stringify(result)
      );

      if (!response.ok) {
        console.error(
          `Expo push batch failed with HTTP ${response.status}:`,
          JSON.stringify(result)
        );
        continue;
      }

      const tickets = Array.isArray(result?.data)
        ? result.data
        : result?.data
          ? [result.data]
          : [];

      for (let i = 0; i < tickets.length; i += 1) {
        const item = tickets[i];
        const row = batchRows[i];
        if (!row) continue;

        if (item?.status === "ok") {
          successfulSends += 1;
          await markTokenSent(row.id, type);
        } else if (
          item?.status === "error" &&
          item?.details?.error === "DeviceNotRegistered"
        ) {
          await removeTokenByRowId(row.id);
          console.log("Removed unregistered token:", row.token);
        } else if (item?.status === "error") {
          console.error(
            "Expo rejected push token:",
            row.token,
            item?.message || item?.details?.error || "Unknown error"
          );
        }
      }
    }

    console.log(
      `Push delivery finished: ${successfulSends}/${eligibleRows.length} accepted by Expo`
    );

    return successfulSends > 0;
  } catch (error) {
    console.error("Push send failed:", error);
    return false;
  }
}

function deriveRiskBucket(intelligence) {
  if (!intelligence) return "medium";

  const model = intelligence.intelligenceModel || {};
  const price = number(intelligence.price);
  const fair = number(intelligence.fairValueUpper);
  const premium = number(intelligence.premiumUpper);
  const bias = model?.stableBias?.label;

  if (bias === "Distribution Risk" || (price > premium && premium > 0)) {
    return "high";
  }

  if (bias === "Accumulation Bias" || (price <= fair && fair > 0)) {
    return "low";
  }

  return "medium";
}

function deriveAntiFomoState(marketData) {
  if (!marketData) return false;

  const fearGreed = number(marketData?.fearGreed?.value);
  const change24h = number(marketData?.change24hPct);
  const rangePos30 = number(marketData?.rangePos30);
  const volRatio = number(marketData?.volRatio);

  return (
    rangePos30 > 80 ||
    fearGreed >= 72 ||
    (change24h > 3.2 && volRatio >= 1.2) ||
    (fearGreed >= 68 && rangePos30 > 76)
  );
}

function deriveMarketPhase(marketAdvanced) {
  if (!marketAdvanced) return "neutral";

  const drawdown = number(marketAdvanced.drawdown);
  const perf30d = number(marketAdvanced.perf30d);
  const perf90d = number(marketAdvanced.perf90d);
  const price = number(marketAdvanced.price);
  const accumulationUpper = number(marketAdvanced.accumulationUpper);
  const premiumUpper = number(marketAdvanced.premiumUpper);

  if (drawdown <= -45 && perf30d < 0) return "accumulation";
  if (perf30d > 8 && perf90d > 15 && price < premiumUpper) return "markup";
  if (price >= premiumUpper && perf30d > 0) return "distribution";
  if (perf30d < -8 && perf90d < 0) return "markdown";
  if (price <= accumulationUpper && perf30d <= 0) return "accumulation";

  return "neutral";
}
function getEntryRiskRank(label) {
  const ranks = {
    Low: 0,
    Medium: 1,
    High: 2,
    low: 0,
    medium: 1,
    high: 2,
  };
  return ranks[label] ?? 1;
}

function getClarityRank(label) {
  const ranks = {
    Low: 0,
    Medium: 1,
    High: 2,
  };
  return ranks[label] ?? 1;
}

function shouldSendReminderPush(rows) {
  if (!Array.isArray(rows) || !rows.length) return false;
  return rows.some((row) => rowCanReceivePush(row, PUSH_REMINDER_MIN_INTERVAL_MS));
}


async function processPushSignals() {
  try {
    const [intelligence, marketData, marketAdvanced] = await Promise.all([
      withCache("intelligence", INTELLIGENCE_TTL, getIntelligencePayload, {
        allowStaleOnError: true,
      }),
      withCache("market-data", MARKET_DATA_TTL, getMarketDataPayload, {
        allowStaleOnError: true,
      }),
      withCache("market-advanced", MARKET_ADVANCED_TTL, getMarketAdvancedPayload, {
        allowStaleOnError: true,
      }),
    ]);

    const dashboardSignal = marketData?.finalInvestorSignal || {};
    const marketClarity = marketData?.marketClarity || {};

    // Pushes should follow the same user-facing reads people see in the app,
    // not only the slower macro Intelligence bias. This keeps them useful as a
    // light reminder without turning them into trading calls.
    const currentSignal = dashboardSignal.signal || intelligence?.investorBias || null;
    const currentRisk = dashboardSignal.entryRisk || deriveRiskBucket(intelligence);
    const currentAntiFomo = Boolean(
      dashboardSignal.antiFomoActive ||
      deriveAntiFomoState(marketData) ||
      intelligence?.stability?.antiFomoAdjusted
    );
    const currentPhase = marketAdvanced?.cyclePhase?.phase || deriveMarketPhase(marketAdvanced);
    const currentClarity = marketClarity.level || null;
    const currentRiskState = intelligence?.riskState || intelligence?.intelligenceModel?.riskState || null;
    const currentRiskLevel = intelligence?.riskLevel || intelligence?.intelligenceModel?.riskLevel || null;

    const debugState = pushStateSummary({
      currentSignal,
      currentRisk,
      currentAntiFomo,
      currentPhase,
      currentClarity,
      currentRiskState,
      currentRiskLevel,
    });

    if (
      PUSH_RUNTIME_STATE.lastSignal === null &&
      PUSH_RUNTIME_STATE.lastRisk === null &&
      PUSH_RUNTIME_STATE.lastPhase === null
    ) {
      PUSH_RUNTIME_STATE.lastSignal = currentSignal;
      PUSH_RUNTIME_STATE.lastRisk = currentRisk;
      PUSH_RUNTIME_STATE.lastPhase = currentPhase;
      PUSH_RUNTIME_STATE.lastAntiFomo = currentAntiFomo;
      PUSH_RUNTIME_STATE.lastClarity = currentClarity;
      PUSH_RUNTIME_STATE.lastRiskState = currentRiskState;
      PUSH_RUNTIME_STATE.lastRiskLevel = currentRiskLevel;
      console.log("Push runtime state bootstrapped:", JSON.stringify(debugState));
      return;
    }

    console.log("Push debug:", JSON.stringify(debugState));

    const pushEvents = [];
    const previousSignalRank = getDashboardSignalRank(PUSH_RUNTIME_STATE.lastSignal);
    const currentSignalRank = getDashboardSignalRank(currentSignal);
    const previousEntryRiskRank = getEntryRiskRank(PUSH_RUNTIME_STATE.lastRisk);
    const currentEntryRiskRank = getEntryRiskRank(currentRisk);
    const previousRiskStateRank = getRiskStateRank(PUSH_RUNTIME_STATE.lastRiskState);
    const currentRiskStateRank = getRiskStateRank(currentRiskState);
    const previousRiskLevelRank = getRiskLevelRank(PUSH_RUNTIME_STATE.lastRiskLevel);
    const currentRiskLevelRank = getRiskLevelRank(currentRiskLevel);
    const previousClarityRank = getClarityRank(PUSH_RUNTIME_STATE.lastClarity);
    const currentClarityRank = getClarityRank(currentClarity);

    if (
      PUSH_RUNTIME_STATE.lastSignal &&
      currentSignal &&
      PUSH_RUNTIME_STATE.lastSignal !== currentSignal
    ) {
      if (currentSignalRank < previousSignalRank) {
        pushEvents.push({
          type: "signal_down",
          reason: `${PUSH_RUNTIME_STATE.lastSignal} -> ${currentSignal}`,
        });
      } else if (currentSignalRank > previousSignalRank) {
        pushEvents.push({
          type: "signal_up",
          reason: `${PUSH_RUNTIME_STATE.lastSignal} -> ${currentSignal}`,
        });
      }
    }

    if (
      PUSH_RUNTIME_STATE.lastRisk &&
      currentRisk &&
      currentEntryRiskRank > previousEntryRiskRank &&
      (currentRisk === "High" || currentRisk === "high")
    ) {
      pushEvents.push({
        type: "risk",
        reason: `entry_risk ${PUSH_RUNTIME_STATE.lastRisk} -> ${currentRisk}`,
      });
    }

    if (
      PUSH_RUNTIME_STATE.lastRiskState &&
      currentRiskState &&
      currentRiskStateRank > previousRiskStateRank &&
      currentRiskStateRank >= getRiskStateRank("Watchful Structure")
    ) {
      pushEvents.push({
        type: "risk",
        reason: `risk_state ${PUSH_RUNTIME_STATE.lastRiskState} -> ${currentRiskState}`,
      });
    }

    if (
      PUSH_RUNTIME_STATE.lastRiskLevel &&
      currentRiskLevel &&
      currentRiskLevelRank > previousRiskLevelRank &&
      currentRiskLevelRank >= getRiskLevelRank("Medium–High Risk")
    ) {
      pushEvents.push({
        type: "risk",
        reason: `risk_level ${PUSH_RUNTIME_STATE.lastRiskLevel} -> ${currentRiskLevel}`,
      });
    }

    if (
      PUSH_RUNTIME_STATE.lastClarity &&
      currentClarity &&
      currentClarityRank < previousClarityRank &&
      currentClarity === "Low"
    ) {
      pushEvents.push({
        type: "risk",
        reason: `clarity ${PUSH_RUNTIME_STATE.lastClarity} -> ${currentClarity}`,
      });
    }

    // Anti-FOMO is important even if the exact false -> true transition was missed
    // while the service was sleeping. sendPushNotification still enforces max 1
    // push per token per day, so this stays non-spammy.
    if (currentAntiFomo === true) {
      pushEvents.push({
        type: "fomo",
        reason: PUSH_RUNTIME_STATE.lastAntiFomo === false
          ? "anti_fomo_activated"
          : "anti_fomo_active_daily_guard",
      });
    }

    if (
      PUSH_RUNTIME_STATE.lastPhase &&
      currentPhase &&
      currentPhase !== "neutral" &&
      currentPhase !== PUSH_RUNTIME_STATE.lastPhase
    ) {
      if (currentPhase === "Markup" || currentPhase === "markup") {
        pushEvents.push({
          type: "phase_markup",
          reason: `${PUSH_RUNTIME_STATE.lastPhase} -> ${currentPhase}`,
        });
      } else if (currentPhase === "Distribution" || currentPhase === "distribution") {
        pushEvents.push({
          type: "phase_distribution",
          reason: `${PUSH_RUNTIME_STATE.lastPhase} -> ${currentPhase}`,
        });
      } else if (currentPhase === "Markdown" || currentPhase === "markdown") {
        pushEvents.push({
          type: "phase_markdown",
          reason: `${PUSH_RUNTIME_STATE.lastPhase} -> ${currentPhase}`,
        });
      } else if (currentPhase === "Accumulation" || currentPhase === "accumulation" || currentPhase === "Macro Bottom") {
        pushEvents.push({
          type: "phase_accumulation",
          reason: `${PUSH_RUNTIME_STATE.lastPhase} -> ${currentPhase}`,
        });
      }
    }

    const selectedEvent = selectHighestPriorityPushEvent(pushEvents);

    if (selectedEvent) {
      console.log(
        `Auto push trigger: ${selectedEvent.type} (${selectedEvent.reason}); candidates=${pushEvents
          .map((event) => event.type)
          .join(",")}`
      );
      await sendPushNotification(selectedEvent.type);
    } else {
      const rows = await getRegisteredTokens();
      if (shouldSendReminderPush(rows)) {
        console.log("Auto push trigger: reminder (cooldown elapsed); candidates=reminder");
        await sendPushNotification("reminder", { minIntervalMs: PUSH_REMINDER_MIN_INTERVAL_MS });
      } else {
        console.log("Push skipped: no eligible market event");
      }
    }

    PUSH_RUNTIME_STATE.lastSignal = currentSignal;
    PUSH_RUNTIME_STATE.lastRisk = currentRisk;
    PUSH_RUNTIME_STATE.lastPhase = currentPhase;
    PUSH_RUNTIME_STATE.lastAntiFomo = currentAntiFomo;
    PUSH_RUNTIME_STATE.lastClarity = currentClarity;
    PUSH_RUNTIME_STATE.lastRiskState = currentRiskState;
    PUSH_RUNTIME_STATE.lastRiskLevel = currentRiskLevel;
  } catch (error) {
    console.error("Push processing failed:", error);
  }
}

async function fetchBinanceTicker24h() {
  return withCache(
    "binance_ticker_24h",
    BINANCE_TICKER_TTL,
    async () => {
      const data = await fetchJsonWithStaleFallback(
        `${BINANCE_MARKET_BASE_URL}/api/v3/ticker/24hr?symbol=BTCUSDT`,
        "binance_ticker_24h"
      );

      if (!isValidTicker(data)) {
  console.warn("Invalid Binance ticker, using fallback");

  if (LAST_GOOD_TICKER) {
    return LAST_GOOD_TICKER;
  }

  return null;
}

LAST_GOOD_TICKER = data;
return data;

    },
    { allowStaleOnError: true }
  );
}

async function fetchBinanceKlinesDaily(limit = 120) {
  const cacheKey = `binance_klines_1d_${limit}`;

  return withCache(
    cacheKey,
    BINANCE_KLINES_1D_TTL,
    async () => {
      const data = await fetchJsonWithStaleFallback(
        `${BINANCE_MARKET_BASE_URL}/api/v3/klines?symbol=BTCUSDT&interval=1d&limit=${limit}`,
        cacheKey
      );

      if (!Array.isArray(data) || data.length === 0) {
        console.warn("Invalid/empty Binance daily klines, using stale fallback:", cacheKey);

        const stale = getCache(cacheKey, true);
        if (Array.isArray(stale) && stale.length > 0) {
          return stale;
        }

        return null;
      }

      return data;
    },
    { allowStaleOnError: true }
  );
}

async function fetchBinanceKlines4h(limit = 180) {
  const cacheKey = `binance_klines_4h_${limit}`;

  return withCache(
    cacheKey,
    BINANCE_KLINES_4H_TTL,
    async () => {
      const data = await fetchJsonWithStaleFallback(
        `${BINANCE_MARKET_BASE_URL}/api/v3/klines?symbol=BTCUSDT&interval=4h&limit=${limit}`,
        cacheKey
      );

      if (!Array.isArray(data) || data.length === 0) {
        console.warn("Invalid/empty Binance 4h klines, using stale fallback:", cacheKey);

        const stale = getCache(cacheKey, true);
        if (Array.isArray(stale) && stale.length > 0) {
          return stale;
        }

        return null;
      }

      return data;
    },
    { allowStaleOnError: true }
  );
}

async function fetchBinanceKlinesWeekly(limit = 260) {
  const cacheKey = `binance_klines_1w_${limit}`;

  return withCache(
    cacheKey,
    BINANCE_KLINES_1W_TTL,
    async () => {
      const data = await fetchJsonWithStaleFallback(
        `${BINANCE_MARKET_BASE_URL}/api/v3/klines?symbol=BTCUSDT&interval=1w&limit=${limit}`,
        cacheKey
      );

      if (!Array.isArray(data) || data.length === 0) {
        console.warn("Invalid/empty Binance weekly klines, using stale fallback:", cacheKey);

        const stale = getCache(cacheKey, true);
        if (Array.isArray(stale) && stale.length > 0) {
          return stale;
        }

        return null;
      }

      return data;
    },
    { allowStaleOnError: true }
  );
}

async function fetchBinanceTrades(limit = 1000) {
  const cacheKey = `binance_trades_${limit}`;

  return withCache(
    cacheKey,
    BINANCE_TRADES_TTL,
    async () => {
      const data = await fetchJsonWithStaleFallback(
        `${BINANCE_MARKET_BASE_URL}/api/v3/trades?symbol=BTCUSDT&limit=${limit}`,
        cacheKey
      );

      if (!Array.isArray(data) || data.length === 0) {
        console.warn("Invalid/empty Binance trades, using stale fallback:", cacheKey);

        const stale = getCache(cacheKey, true);
        if (Array.isArray(stale) && stale.length > 0) {
          return stale;
        }

        return null;
      }

      return data;
    },
    { allowStaleOnError: true }
  );
}

async function fetchCoinGeckoGlobal() {
  return withCache(
    "coingecko_global",
    COINGECKO_TTL,
    async () => {
      const data = await fetchJsonWithStaleFallback(
        "https://api.coingecko.com/api/v3/global",
        "coingecko_global",
        OPTIONAL_UPSTREAM_TIMEOUT_MS,
        OPTIONAL_UPSTREAM_ATTEMPTS
      );

      if (!data) {
  console.warn("CoinGecko unavailable, returning null");
  return null;
}
      return data;
    },
    { allowStaleOnError: true }
  );
}

async function fetchFearGreed() {
  return withCache(
    "fear_greed",
    FEAR_GREED_TTL,
    async () => {
      const data = await fetchJsonWithStaleFallback(
        "https://api.alternative.me/fng/?limit=1&format=json",
        "fear_greed",
        OPTIONAL_UPSTREAM_TIMEOUT_MS,
        OPTIONAL_UPSTREAM_ATTEMPTS
      );

if (!data) {
  console.warn("Fear & Greed unavailable, returning null");
  return null;
}

     return data;
    },
    { allowStaleOnError: true }
  );
}


function safeNumber(value, fallback = null) {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : fallback;
}

function getDashboardTrend({
  perf30d,
  perf90d,
  price,
  high30d,
  low30d,
  high90d,
  low90d,
  change24h,
  volRatio,
  fearGreedValue,
}) {
  const pos30Raw = calculateRangePosition(price, high30d, low30d);
  const pos90Raw = calculateRangePosition(price, high90d, low90d);
  const pos30 = Number.isFinite(pos30Raw) ? pos30Raw : 50;
  const pos90 = Number.isFinite(pos90Raw) ? pos90Raw : 50;
  const p30 = safeNumber(perf30d, 0);
  const p90 = safeNumber(perf90d, 0);
  const ch24 = safeNumber(change24h, 0);
  const vr = safeNumber(volRatio, 1);
  const fng = safeNumber(fearGreedValue, 50);

  const antiFomo =
    pos30 > 80 ||
    pos90 > 84 ||
    fng >= 72 ||
    (ch24 > 3.2 && vr >= 1.2) ||
    (fng >= 68 && pos30 > 76);

  const reboundOnly = ch24 > 0 && (p30 < 0 || pos30 < 45 || vr < 1.0);
  const upperRangeWithoutBreadth = pos90 > 76 && vr < 1.08 && fng >= 55;

  if (p90 <= -10 || (p30 <= -6 && pos90 < 62)) {
    return "Bearish";
  }

  if (p30 <= -3 && pos30 <= 48) {
    return "Weakening";
  }

  // Bullish is intentionally strict: it needs multi-week confirmation, not only a 24h bounce.
  if (
    p90 >= 16 &&
    p30 >= 6 &&
    pos30 >= 55 &&
    pos90 >= 48 &&
    vr >= 1.0 &&
    !antiFomo &&
    !upperRangeWithoutBreadth
  ) {
    return "Bullish";
  }

  if (p30 >= 3 && p90 >= -3 && pos30 >= 42 && !reboundOnly) {
    return "Recovery";
  }

  if (reboundOnly) {
    return "Range";
  }

  return "Range";
}

function getDashboardVolatility({ change24h, perf7d, atr14Pct, atr30Pct }) {
  const abs24 = Math.abs(safeNumber(change24h, 0));
  const abs7 = Math.abs(safeNumber(perf7d, 0));
  const atr14 = safeNumber(atr14Pct, 0);
  const atr30 = safeNumber(atr30Pct, 0);

  if (abs24 >= 3.6 || abs7 >= 9 || atr14 >= 4.8 || atr30 >= 4.4) return "High";
  if (abs24 <= 1.1 && abs7 <= 3.5 && atr14 > 0 && atr14 <= 2.6) return "Low";
  return "Moderate";
}

function getDashboardLiquidity({ volRatio, rangePos30, change24h }) {
  const vr = safeNumber(volRatio, 1);
  const pos30 = safeNumber(rangePos30, 50);
  const ch24 = safeNumber(change24h, 0);

  if (vr >= 1.22 && pos30 < 82) return "Strong";
  if (vr >= 1.08 && ch24 >= 0 && pos30 < 78) return "Supportive";
  if (vr <= 0.78 || (pos30 > 84 && vr < 1.05)) return "Thin";
  return "Neutral";
}

function scoreToDashboardSignal(score) {
  if (score >= 90) return "Strong Buy";
  if (score >= 78) return "Buy";
  if (score >= 58) return "Constructive";
  if (score >= 42) return "Caution";
  return "Risk-Off";
}

function getDashboardConviction(signal, confidence) {
  if (signal === "Strong Buy" || confidence >= 85) return "High";
  if (signal === "Buy" || signal === "Constructive" || confidence >= 68) return "Medium";
  return "Low";
}

function buildDashboardMarketStructure(metrics) {
  const perf7d = percentChange(metrics.price, metrics.close7d);
  const rangePos30 = calculateRangePosition(metrics.price, metrics.high30d, metrics.low30d);
  const rangePos90 = calculateRangePosition(metrics.price, metrics.high90d, metrics.low90d);

  const rawTrend = getDashboardTrend({
    perf30d: metrics.perf30d,
    perf90d: metrics.perf90d,
    price: metrics.price,
    high30d: metrics.high30d,
    low30d: metrics.low30d,
    high90d: metrics.high90d,
    low90d: metrics.low90d,
    change24h: metrics.change24h,
    volRatio: metrics.volRatio,
    fearGreedValue: safeNumber(metrics.fearGreed?.value, 50),
  });
  const trend = applyDashboardTrendConfirmation(rawTrend);

  const volatility = getDashboardVolatility({
    change24h: metrics.change24h,
    perf7d,
    atr14Pct: metrics.atr14Pct,
    atr30Pct: metrics.atr30Pct,
  });

  const liquidity = getDashboardLiquidity({
    volRatio: metrics.volRatio,
    rangePos30,
    change24h: metrics.change24h,
  });

  return { trend, volatility, liquidity };
}

function buildDashboardFinalSignal(metrics) {
  const structure = buildDashboardMarketStructure(metrics);
  const fearGreedValue = safeNumber(metrics.fearGreed?.value, 50);
  const rawRangePos30 = calculateRangePosition(metrics.price, metrics.high30d, metrics.low30d);
  const rawRangePos90 = calculateRangePosition(metrics.price, metrics.high90d, metrics.low90d);
  const rangePos30 = Number.isFinite(rawRangePos30) ? rawRangePos30 : 50;
  const rangePos90 = Number.isFinite(rawRangePos90) ? rawRangePos90 : 50;
  const perf30d = safeNumber(metrics.perf30d, 0);
  const change24h = safeNumber(metrics.change24h, 0);
  const volRatio = safeNumber(metrics.volRatio, 1);
  const flow = safeNumber(metrics.btcFlow24hUsd, 0);

  const perf90d = safeNumber(metrics.perf90d, 0);
  const cycleHeatScore =
    (rangePos90 >= 88 ? 2 : rangePos90 >= 78 ? 1 : 0) +
    (rangePos30 >= 82 ? 1 : 0) +
    (fearGreedValue >= 72 ? 2 : fearGreedValue >= 62 ? 1 : 0) +
    (perf90d >= 22 && perf30d >= 7 ? 1 : 0) +
    (volRatio >= 1.25 && change24h > 2.5 ? 1 : 0);

  let cyclePosition = "Mid Cycle";
  if (rangePos90 < 32 && perf90d <= 4) {
    cyclePosition = "Early Cycle";
  } else if (rangePos90 < 64) {
    cyclePosition = "Mid Cycle";
  } else if (rangePos90 < 86 || cycleHeatScore < 4) {
    cyclePosition = "Late Cycle";
  } else {
    cyclePosition = "Peak Risk";
  }

  const accumulationBehaviorSignal =
    (perf30d > 0 && change24h <= 0) ||
    (rangePos90 < 55 && fearGreedValue <= 40);

  const distributionBehaviorSignal =
    (perf30d < 0 && change24h < 0) ||
    (rangePos90 > 72 && fearGreedValue >= 68);

  // Conflicting behavior evidence should remain neutral instead of allowing
  // the first matching branch to flip the label between opposite states.
  const holderBehavior =
    accumulationBehaviorSignal === distributionBehaviorSignal
      ? "Neutral"
      : accumulationBehaviorSignal
        ? "Accumulating"
        : "Distributing";

  // Dashboard valuation is deliberately independent from entry-risk and
  // downside-pressure filters.  A cheap price must not be relabelled Fair
  // Value merely because the market is still weak.
  const undervaluedCandidate =
    rangePos30 <= 20 &&
    rangePos90 <= 40 &&
    fearGreedValue <= 20;

  const overheatedZone =
    rangePos30 >= 74 ||
    rangePos90 >= 86 ||
    fearGreedValue >= 72;

  const marketState =
    undervaluedCandidate
      ? "Undervalued"
      : overheatedZone
        ? "Overheated"
        : "Fair Value";

  const antiFomoActive =
    rangePos30 > 80 ||
    rangePos90 > 84 ||
    fearGreedValue >= 72 ||
    (change24h > 3.2 && structure.volatility === "High") ||
    (change24h > 2.2 && structure.liquidity === "Thin") ||
    (fearGreedValue >= 68 && rangePos30 > 76);

  let score = 50;

  if (structure.trend === "Bullish") score += 10;
  if (structure.trend === "Recovery") score += 5;
  if (structure.trend === "Weakening") score -= 6;
  if (structure.trend === "Bearish") score -= 14;

  if (structure.liquidity === "Strong") score += 8;
  if (structure.liquidity === "Supportive") score += 3;
  if (structure.liquidity === "Thin") score -= 10;

  if (fearGreedValue <= 30 && rangePos90 < 58) score += 10;
  if (fearGreedValue >= 72 || rangePos30 > 82) score -= 12;

  if (rangePos90 < 35) score += 8;
  if (cyclePosition === "Late Cycle") score -= 5;
  if (cyclePosition === "Peak Risk") score -= 12;

  if (perf30d > 0 && change24h <= 0) score += 5;
  if (perf30d < 0 && change24h < 0) score -= 6;

  if (volRatio >= 1.2) score += 4;
  if (volRatio <= 0.82) score -= 4;

  if (flow > 250_000_000 && change24h >= 0) score += 4;
  if (flow < -250_000_000 && change24h <= 0) score -= 5;

  if (structure.trend === "Bullish" && fearGreedValue <= 35 && rangePos90 < 55) score += 4;
  if (structure.trend === "Bearish" && fearGreedValue >= 60) score -= 4;
  if (cyclePosition === "Late Cycle" && structure.liquidity !== "Strong") score -= 3;
  if (cyclePosition === "Peak Risk" && marketState !== "Undervalued") score -= 5;

  score = clamp(Math.round(score), 10, 98);

 let rawSignal = scoreToDashboardSignal(score);

if (rawSignal === "Strong Buy" && (antiFomoActive || structure.liquidity !== "Strong" || cyclePosition !== "Early Cycle")) {
  rawSignal = "Buy";
}

if (
  rawSignal === "Buy" &&
  (
    antiFomoActive ||
    structure.trend !== "Bullish" ||
    cyclePosition !== "Early Cycle" ||
    marketState !== "Undervalued"
  )
) {
  rawSignal = score >= 58 ? "Constructive" : "Caution";
}

const macroSignalCap =
  cyclePosition === "Late Cycle" ||
  cyclePosition === "Peak Risk" ||
  marketState === "Overheated" ||
  holderBehavior === "Distributing";

const weakStructureCap =
  structure.trend === "Bearish" ||
  structure.trend === "Weakening" ||
  structure.liquidity === "Thin";

const notAsymmetricInvestorSetup =
  marketState !== "Undervalued" &&
  cyclePosition !== "Early Cycle" &&
  structure.trend !== "Bullish";

if (rawSignal === "Constructive" && (macroSignalCap || weakStructureCap || notAsymmetricInvestorSetup)) {
  rawSignal = "Caution";
}

if ((rawSignal === "Constructive" || rawSignal === "Caution") && (structure.trend === "Bearish" || marketState === "Overheated")) {
  rawSignal = score >= 42 ? "Caution" : "Risk-Off";
}

const signal = applyDashboardSignalConfirmation(rawSignal);
  
 let confidence = 46;
  const alignmentCount = [
    structure.trend === "Bullish" || structure.trend === "Recovery",
    structure.liquidity === "Strong" || structure.liquidity === "Supportive",
    marketState === "Undervalued",
    holderBehavior === "Accumulating",
    !antiFomoActive,
    cyclePosition === "Early Cycle" || cyclePosition === "Mid Cycle",
  ].filter(Boolean).length;

  confidence += alignmentCount * 7;
  confidence += clamp(Math.abs(score - 50) * 0.72, 0, 20);
  if (antiFomoActive) confidence -= 10;
  if (structure.liquidity === "Thin") confidence -= 7;
  if (marketState === "Fair Value" && holderBehavior === "Neutral") confidence -= 3;
  if (structure.volatility === "High" && signal !== "Strong Buy") confidence -= 4;
  if ((metrics.dataHealth?.missing ?? 0) > 0) confidence -= (metrics.dataHealth?.missing ?? 0) * 8;
  confidence = clamp(Math.round(confidence), 42, 95);

  const conviction = getDashboardConviction(signal, confidence);

  let entryRiskScore = 0;
  if (structure.volatility === "High") entryRiskScore += 2;
  else if (structure.volatility === "Moderate") entryRiskScore += 1;
  if (structure.trend === "Weakening") entryRiskScore += 1;
  if (structure.trend === "Bearish") entryRiskScore += 2;
  if (marketState === "Overheated") entryRiskScore += 2;
  if (marketState === "Fair Value" && cyclePosition !== "Early Cycle") entryRiskScore += 1;
  if (antiFomoActive) entryRiskScore += 2;
  if (holderBehavior === "Distributing") entryRiskScore += 1;
  if (structure.liquidity !== "Strong") entryRiskScore += cyclePosition === "Late Cycle" ? 1 : 0;
  if (signal === "Caution") entryRiskScore += 1;
  if (signal === "Risk-Off") entryRiskScore += 2;
  if (cyclePosition === "Late Cycle") entryRiskScore += 1;
  if (cyclePosition === "Peak Risk") entryRiskScore += 3;

  let entryRisk = "Low";
if (entryRiskScore >= 5) entryRisk = "High";
else if (entryRiskScore >= 2) entryRisk = "Medium";

  if ((cyclePosition === "Late Cycle" || cyclePosition === "Peak Risk") && entryRisk === "Low") {
    entryRisk = "Medium";
  }
  if (cyclePosition === "Peak Risk" && marketState !== "Undervalued" && entryRisk === "Medium") {
    entryRisk = "High";
  }

  let summary =
    "Bitcoin is in a balanced regime. Conditions do not justify aggressive action, so this dashboard leans toward patience rather than forced conviction.";
  if (signal === "Strong Buy") {
    summary = "This is a rare high-confluence window. Structure, valuation and behavior are aligned strongly enough to support an exceptional accumulation setup.";
  } else if (signal === "Buy") {
    summary = "The setup is constructive enough for a buy bias, but only because structure, valuation and behavior are aligned. This state is intentionally strict.";
  } else if (signal === "Constructive") {
    summary = "The backdrop is improving, but it is not fully asymmetric yet. This favors selective entries and monitoring, not blind aggression.";
  } else if (signal === "Caution") {
    summary = "The market still has constructive elements, but the quality of the setup is not strong enough to justify aggressive investor entries.";
  } else if (signal === "Risk-Off") {
    summary = "The current environment is too fragile for constructive positioning. Defensive risk management is more appropriate than trying to force a bullish interpretation here.";
  }

  const detail =
    signal === "Buy" || signal === "Strong Buy"
      ? `Price is supported by a healthier backdrop: ${structure.trend.toLowerCase()} trend, ${structure.volatility.toLowerCase()} volatility and ${structure.liquidity.toLowerCase()} liquidity.`
      : signal === "Constructive"
        ? "The backdrop is improving, but it is not fully aligned yet. Better confirmation would make the case stronger."
        : signal === "Caution"
          ? "Caution means the market is not offering a clean investor entry yet. Usually something important is still missing."
          : "The dashboard is reading a defensive regime. Preserving capital matters more here than forcing a bullish interpretation.";

  const meaning =
    signal === "Strong Buy"
      ? "Strong Buy means a rare, high-conviction alignment."
      : signal === "Buy"
        ? "Buy means the setup is supportive enough for a positive investor bias."
        : signal === "Constructive"
          ? "Constructive means the backdrop is healthy, but not strong enough for an aggressive buy call."
          : signal === "Caution"
            ? "Caution means conditions are not clean enough for a buy signal yet."
            : "Risk-Off means the current regime is too fragile for constructive positioning.";

  const why1 =
    signal === "Risk-Off"
      ? "The model stays defensive because current conditions still favor caution over aggressive positioning."
      : signal === "Caution"
        ? "The setup has some constructive elements, but not enough confirmation to treat it as a clean investor entry."
        : "The broader setup remains constructive, but the model still wants discipline around timing and risk.";
  const why2 =
    confidence >= 75
      ? "The current read is relatively stable, so the model has stronger conviction in the broader market tone."
      : confidence >= 60
        ? "The current read is usable, but still mixed enough that selectivity matters."
        : "The market read is still developing, so patience is more valuable than reacting too quickly.";
  const why3 =
    entryRisk === "High"
      ? "Right now, the model sees elevated entry risk, so waiting for cleaner conditions is the safer approach."
      : entryRisk === "Medium"
        ? "Entry conditions are acceptable but not ideal, which is why the model still prefers a selective approach."
        : "Entry conditions are relatively calm, but the model still favors confirmation over impulsive action.";

  let positioning = {
    title: "Positioning Strategy",
    stance: "Hold neutral size",
    intro: "Suggested positioning under current conditions.",
    action: "Keep exposure measured and avoid forcing size until the setup becomes cleaner.",
    rationale: "Signals are mixed, so preserving flexibility matters more than chasing a move that is not fully confirmed.",
  };
  if ((signal === "Buy" || signal === "Strong Buy") && entryRisk === "Low") {
    positioning = {
      title: "Positioning Strategy",
      stance: "Light accumulation",
      intro: "Suggested positioning under current conditions.",
      action: "Gradual accumulation makes sense here. Add in measured stages rather than trying to time one exact entry.",
      rationale: "Structure, valuation and holder behavior are aligned well enough to support constructive exposure without requiring aggressive full-size positioning.",
    };
  } else if ((signal === "Buy" || signal === "Strong Buy") && entryRisk === "Medium") {
    positioning = {
      title: "Positioning Strategy",
      stance: "Staged accumulation",
      intro: "Suggested positioning under current conditions.",
      action: "Use smaller staged entries rather than committing full size at once. Add only as the setup continues to confirm.",
      rationale: "The investor signal is positive, but medium entry risk makes gradual exposure more appropriate than aggressive sizing.",
    };
  } else if (signal === "Constructive") {
    positioning = {
      title: "Positioning Strategy",
      stance: "Selective scaling",
      intro: "Suggested positioning under current conditions.",
      action: "Keep entries smaller and staged. Build exposure only if you want participation without overcommitting.",
      rationale: "The backdrop is improving, but it still lacks full alignment. This supports selective scaling more than aggressive conviction.",
    };
  } else if (signal === "Caution") {
    positioning = {
      title: "Positioning Strategy",
      stance: "Wait for cleaner structure",
      intro: "Suggested positioning under current conditions.",
      action: "Stay patient and let the market show stronger confirmation or a more attractive pullback before adding meaningful size.",
      rationale: "The setup is not broken, but it is not clean enough for confident sizing. Better entries often appear after structure improves or price resets.",
    };
  } else if (signal === "Risk-Off") {
    positioning = {
      title: "Positioning Strategy",
      stance: "Wait for lower entries",
      intro: "Suggested positioning under current conditions.",
      action: "Avoid forcing exposure here. Keep capital defensive until price or structure improves materially.",
      rationale: "The environment still looks fragile, so waiting for lower prices or clearer confirmation is more sensible than treating this as a routine buy zone.",
    };
  }

  return {
    signal,
    confidence,
    modelConfidence: confidence,
    conviction,
    entryRisk,
    summary,
    meaning,
    tone: summary,
    detail,
    why1,
    why2,
    why3,
    reasons: [why1, why2, why3],
    cyclePosition,
    marketState,
    holderBehavior,
    positioning,
    marketStructure: structure,
    antiFomoActive,
    score,
  };
}

function buildDashboardMarketClarity(signal) {
  let stabilityScore = 0;
  let stabilityLabel = "Mixed";

  const stageLooksStable =
    signal.cyclePosition === "Early Cycle" ||
    signal.cyclePosition === "Mid Cycle" ||
    signal.cyclePosition === "Late Cycle";

  if (
    stageLooksStable &&
    signal.confidence >= 72 &&
    signal.marketStructure.volatility !== "High"
  ) {
    stabilityScore = 2;
    stabilityLabel = "Stable";
  } else if (signal.confidence >= 58 && signal.marketStructure.volatility !== "High") {
    stabilityScore = 1;
    stabilityLabel = "Mixed";
  } else {
    stabilityScore = 0;
    stabilityLabel = "Unstable";
  }

  let trapRisk = "Low";
  if (
    signal.antiFomoActive ||
    signal.entryRisk === "High" ||
    signal.cyclePosition === "Peak Risk"
  ) {
    trapRisk = "High";
  } else if (
    signal.entryRisk === "Medium" ||
    signal.marketStructure.volatility === "High" ||
    signal.signal === "Caution"
  ) {
    trapRisk = "Medium";
  }

  let investorMode = "Neutral";
  let investorScore = 1;
  if (
    signal.signal === "Constructive" ||
    signal.signal === "Buy" ||
    signal.signal === "Strong Buy"
  ) {
    investorMode = "Constructive";
    investorScore = 2;
  } else if (signal.signal === "Risk-Off") {
    investorMode = "Risk-Off";
    investorScore = 0;
  }

  const trapScore = trapRisk === "Low" ? 2 : trapRisk === "Medium" ? 1 : 0;
  const antiFomoScore = signal.antiFomoActive ? 0 : 2;
  const score = stabilityScore + trapScore + antiFomoScore + investorScore;

  let level = "Medium";
  let status = "Mixed / Developing Structure";
  let description = "Structure is forming, but conditions remain mixed. Stay selective.";

  if (score <= 3) {
    level = "Low";
    status = "Choppy / Low Edge Quality";
    description = "Market is choppy. Signals are less reliable. Wait for confirmation.";
  } else if (score <= 6) {
    level = "Medium";
    status = "Mixed / Developing Structure";
    description = "Structure is forming, but conditions remain mixed. Stay selective.";
  } else {
    level = "High";
    status = "Clear / Higher-Quality Conditions";
    description = "Market conditions are clearer, and the current investor read has stronger confirmation.";
  }

  if (
    (trapRisk === "Medium" || trapRisk === "High") &&
    signal.antiFomoActive &&
    investorMode === "Risk-Off"
  ) {
    level = "Low";
    status = "Choppy / Low Edge Quality";
    description = "Market is choppy. Signals are less reliable. Wait for confirmation.";
  }

let clarityScore = 36;
clarityScore += stabilityScore * 10;
clarityScore += investorScore * 8;
clarityScore += antiFomoScore === 2 ? 6 : 0;
clarityScore += trapRisk === "Low" ? 6 : trapRisk === "Medium" ? 2 : -8;
clarityScore += signal.confidence >= 75 ? 4 : signal.confidence >= 62 ? 2 : 0;
clarityScore = clamp(Math.round(clarityScore), 28, 92);

if (level === "Low") clarityScore = clamp(clarityScore, 28, 55);
if (level === "Medium") clarityScore = clamp(clarityScore, 44, 74);
if (level === "High") clarityScore = clamp(clarityScore, 64, 92);

  return {
    level,
    status,
    confidence: clarityScore,
    clarityScore,
    stabilityLabel,
    trapRisk,
    investorMode,
    description,
  };
}



// Market screen logic moved from frontend. Keep this backend-driven.
function formatMoney(value) {
    if (!Number.isFinite(value))
        return "—";
    return `$${Math.round(value).toLocaleString("en-US")}`;
}
function formatPercent(value) {
    if (!Number.isFinite(value))
        return "—";
    return `${value >= 0 ? "+" : ""}${value.toFixed(2)}%`;
}
function getPercentColor(value) {
    if (value > 0)
        return "#00d09c";
    if (value < 0)
        return "#ff5c5c";
    return "#f5b942";
}
function getBadgeColor(label) {
    const green = [
        "Macro Bottom",
        "Deep Value Zone",
        "Accumulation Zone",
        "Strong Recovery",
        "Improving",
        "Active Accumulation",
        "Selective Positioning",
        "Early Expansion Positioning",
        "Established Bottom",
        "Safe Accumulation",
        "Strong Value",
        "Value-Rich",
        "High",
    ];
    const red = [
        "Peak",
        "Overheated Zone",
        "Reduce Risk",
        "No Recovery",
        "Distribution",
        "Extreme Value",
        "Panic Value",
        "Defensive",
        "Late Expansion",
    ];
    const amber = [
        "First Sell-Off",
        "Consolidation",
        "Second Sell-Off",
        "Premium Zone",
        "Fair Value Zone",
        "Neutral",
        "Unclear",
        "Early Recovery",
        "Early Positioning",
        "Wait & Observe",
        "Measured Caution",
        "Range Formation",
        "Pre-Break Move",
        "Initial Breakdown",
        "Continuation",
        "Early Capitulation",
        "Low",
        "Medium",
        "Low–Moderate",
        "Patient",
        "Selective",
        "Balanced",
        "Expensive",
    ];
    if (green.includes(label))
        return "#00d09c";
    if (red.includes(label))
        return "#ff5c5c";
    if (amber.includes(label))
        return "#f5b942";
    return "#f5b942";
}
function getCurrentZone(price, deepValueUpper, accumulationUpper, fairValueUpper, premiumUpper) {
    if (price <= deepValueUpper)
        return "Deep Value Zone";
    if (price <= accumulationUpper)
        return "Accumulation Zone";
    if (price <= fairValueUpper)
        return "Fair Value Zone";
    if (price <= premiumUpper)
        return "Premium Zone";
    return "Overheated Zone";
}
function getValueContext(currentZone) {
    if (currentZone === "Deep Value Zone" || currentZone === "Accumulation Zone") {
        return { label: "Value-Rich", color: "#00d09c" };
    }
    if (currentZone === "Premium Zone" || currentZone === "Overheated Zone") {
        return { label: "Expensive", color: "#ff5c5c" };
    }
    return { label: "Neutral", color: "#f5b942" };
}
function getCyclePhase(price, yearlyHigh, yearlyLow, ath, drawdown, ma200w, currentZone, perf30d, perf90d, dailyCloses = [], dailyLows = []) {
    if (![price, yearlyHigh, yearlyLow, ath, drawdown, ma200w, perf30d, perf90d].every(Number.isFinite) || yearlyHigh <= yearlyLow || price <= 0) {
        return {
            phase: "Consolidation",
            confidence: "Low",
            desc: "The model is waiting for enough valid cycle data before assigning a stronger macro phase.",
            scoreGap: 0,
        };
    }
    const range = yearlyHigh - yearlyLow;
    const position = (price - yearlyLow) / range;
    const distanceFromHighPct = yearlyHigh > 0 ? ((yearlyHigh - price) / yearlyHigh) * 100 : 0;
    const maDiffPct = ma200w > 0 ? ((price - ma200w) / ma200w) * 100 : 0;
    const athDrawdownAbs = Math.abs(drawdown);
    const recentLows = Array.isArray(dailyLows) ? dailyLows.slice(-14).filter(Number.isFinite) : [];
    const priorLows = Array.isArray(dailyLows) ? dailyLows.slice(-28, -14).filter(Number.isFinite) : [];
    const recentLow = recentLows.length ? Math.min(...recentLows) : null;
    const priorLow = priorLows.length ? Math.min(...priorLows) : null;
    const reboundFromRecentLow = Number.isFinite(recentLow) && recentLow > 0
        ? ((price - recentLow) / recentLow) * 100
        : 0;
    const noNewLowAcrossRecentCloses = recentLows.length >= 3
        ? Math.min(...recentLows.slice(-3)) >= recentLow * 0.995
        : false;
    const higherLowStructure = Number.isFinite(recentLow) && Number.isFinite(priorLow)
        ? recentLow >= priorLow * 0.995
        : false;
    const recentClosesHeld = Array.isArray(dailyCloses) && dailyCloses.length >= 3 && Number.isFinite(recentLow)
        ? dailyCloses.slice(-3).every((close) => Number.isFinite(close) && close >= recentLow * 1.03)
        : false;
    const macroBottomStructureConfirmed =
        reboundFromRecentLow >= 6 &&
        noNewLowAcrossRecentCloses &&
        higherLowStructure &&
        recentClosesHeld;
    let peakScore = 0;
    let firstSellScore = 0;
    let consolidationScore = 0;
    let secondSellScore = 0;
    let macroBottomScore = 0;
    peakScore += position >= 0.90 ? 4 : position >= 0.82 ? 2.5 : 0;
    peakScore += currentZone === "Premium Zone" ? 2 : 0;
    peakScore += currentZone === "Overheated Zone" ? 3 : 0;
    peakScore += distanceFromHighPct <= 5 ? 2.5 : distanceFromHighPct <= 10 ? 1.2 : 0;
    peakScore += athDrawdownAbs <= 15 ? 2 : athDrawdownAbs <= 22 ? 1 : 0;
    peakScore += perf30d > 6 ? 1.5 : perf30d > 0 ? 0.8 : 0;
    peakScore += perf90d > 12 ? 1 : 0;
    peakScore += maDiffPct > 18 ? 1 : 0;
    firstSellScore += athDrawdownAbs >= 20 && athDrawdownAbs <= 38 ? 3 : 0;
    firstSellScore += distanceFromHighPct >= 8 && distanceFromHighPct <= 24 ? 1.5 : 0;
    firstSellScore += position >= 0.50 && position <= 0.78 ? 1.8 : 0;
    firstSellScore += perf30d <= 0 && perf30d > -12 ? 2 : 0;
    firstSellScore += perf90d > -15 ? 0.8 : 0;
    firstSellScore +=
        currentZone === "Fair Value Zone" || currentZone === "Premium Zone" ? 1.2 : 0;
    firstSellScore += maDiffPct > 0 ? 0.8 : 0;
    consolidationScore += athDrawdownAbs >= 15 && athDrawdownAbs <= 35 ? 1.3 : 0;
    consolidationScore += position >= 0.35 && position <= 0.65 ? 2.2 : 0;
    consolidationScore += Math.abs(perf30d) < 8 ? 2.2 : 0;
    consolidationScore += Math.abs(perf90d) < 18 ? 1.5 : 0;
    consolidationScore +=
        currentZone === "Fair Value Zone" || currentZone === "Accumulation Zone" ? 1.2 : 0;
    consolidationScore += distanceFromHighPct >= 12 && distanceFromHighPct <= 30 ? 1 : 0;
    consolidationScore += Math.abs(maDiffPct) <= 10 ? 1 : 0;
    secondSellScore += athDrawdownAbs >= 40 ? 2.4 : athDrawdownAbs >= 32 ? 1.2 : 0;
    secondSellScore += position < 0.42 ? 2.2 : position < 0.50 ? 1.1 : 0;
    secondSellScore += perf30d < -4 ? 2.4 : perf30d < 0 ? 1 : 0;
    secondSellScore += perf90d <= 0 ? 1.4 : 0;
    secondSellScore += distanceFromHighPct > 20 ? 1.8 : 0;
    secondSellScore +=
        currentZone === "Fair Value Zone" || currentZone === "Accumulation Zone" ? 1.5 : 0;
    secondSellScore += maDiffPct >= -8 && maDiffPct <= 10 ? 1 : 0;
    macroBottomScore += athDrawdownAbs >= 65 ? 4.2 : athDrawdownAbs >= 58 ? 2.2 : 0;
    macroBottomScore += currentZone === "Deep Value Zone" ? 2.4 : 0;
    macroBottomScore += currentZone === "Accumulation Zone" ? 0.8 : 0;
    macroBottomScore += distanceFromHighPct > 40 ? 1.8 : distanceFromHighPct > 32 ? 1 : 0;
    macroBottomScore += Math.abs(maDiffPct) <= 8 ? 2.2 : Math.abs(maDiffPct) <= 12 ? 1 : 0;
    macroBottomScore += position < 0.20 ? 1.6 : position < 0.28 ? 0.8 : 0;
    macroBottomScore += perf90d < 5 ? 1.1 : 0;
    macroBottomScore += perf30d > -6 && perf30d < 4 ? 1 : 0;
    // Deep value and drawdown alone are not enough for a macro-bottom label.
    // Require a meaningful rebound plus a daily higher-low structure first.
    if (!macroBottomStructureConfirmed) {
        macroBottomScore -= 6;
    }
    if (athDrawdownAbs < 55) {
        macroBottomScore -= 2.4;
    }
    if (perf30d < -10) {
        macroBottomScore -= 1.2;
    }
    if (maDiffPct > 10) {
        macroBottomScore -= 0.9;
    }
    if (athDrawdownAbs > 55) {
        consolidationScore -= 1.2;
        firstSellScore -= 0.8;
    }
    if (athDrawdownAbs < 25) {
        secondSellScore -= 0.8;
        macroBottomScore -= 0.6;
    }
    if (distanceFromHighPct > 12) {
        peakScore -= 1.2;
    }
    if (perf30d < -12 || perf30d > 12) {
        consolidationScore -= 1;
    }

    // A deep corrective structure must not be misclassified as a First
    // Sell-Off merely because the drawdown still sits inside the broad
    // 20-38% first-selloff band. Around the lower range, weak 30/90-day
    // momentum and a drawdown above roughly one third of ATH are materially
    // stronger evidence for the Second Sell-Off phase.
    const deepCorrectionRead =
        athDrawdownAbs >= 34 &&
        perf30d <= -2 &&
        position < 0.55 &&
        distanceFromHighPct >= 24;
    if (deepCorrectionRead) {
        // In a materially deep correction, the broad First Sell-Off band can
        // otherwise win on a cold start even though the structure is already
        // consistent with the later corrective leg. Keep that from resetting
        // the confirmed macro read after a deployment.
        secondSellScore += 4.0;
        firstSellScore -= 3.2;
        consolidationScore -= 1.0;
    }

    const scored = [
        {
            phase: "Peak",
            score: peakScore,
            desc: "The model suggests BTC is in a late-cycle area where upside may still extend, but distribution risk becomes more relevant.",
        },
        {
            phase: "First Sell-Off",
            score: firstSellScore,
            desc: "The model suggests BTC has corrected from higher levels and is likely going through an initial post-peak sell-off phase.",
        },
        {
            phase: "Consolidation",
            score: consolidationScore,
            desc: "The model suggests BTC is currently stabilizing in a transition range without a clearly dominant macro direction yet.",
        },
        {
            phase: "Second Sell-Off",
            score: secondSellScore,
            desc: "The model suggests BTC may be in a deeper corrective leg after consolidation, where downside pressure can still dominate before a durable recovery base is formed.",
        },
        {
            phase: "Macro Bottom",
            score: macroBottomScore,
            desc: "The model suggests BTC is trading in a historically stronger long-term value area, but this should be read as bottoming territory rather than a guaranteed exact final low.",
        },
    ].sort((a, b) => b.score - a.score);
    const best = scored[0];
    const second = scored[1];
    const gap = best.score - second.score;
    const previousStablePhase = MARKET_CYCLE_STATE.stablePhase;
    const previousStableResult = previousStablePhase
        ? scored.find((item) => item.phase === previousStablePhase)
        : null;
    const switchGap =
        previousStableResult && previousStablePhase !== best.phase
            ? best.score - previousStableResult.score
            : gap;
    // On a cold start, use the phase actually supported by the current score
    // model. Do not force an arbitrary "Consolidation" label merely because
    // the previous in-memory phase was lost during a deploy/restart: that can
    // incorrectly turn a live Second Sell-Off read into Pre-Breakout. The
    // normal confirmation and hysteresis rules still protect subsequent
    // transitions from one noisy snapshot.
    const initialCandidatePhase = best.phase;
    const stablePhase = applyMarketCyclePhaseConfirmation(initialCandidatePhase, switchGap);
    const stableResult = scored.find((item) => item.phase === stablePhase) || best;
    const phasePending = stablePhase !== best.phase;
    const scoreMap = Object.fromEntries(
        scored.map((item) => [item.phase, Number(item.score.toFixed(2))])
    );
    let confidence = "Low";
    if (!phasePending) {
        if (gap >= MARKET_CYCLE_STRONG_GAP_THRESHOLD)
            confidence = "High";
        else if (gap >= MARKET_CYCLE_LOW_GAP_THRESHOLD)
            confidence = "Medium";
    }
    return {
        phase: stablePhase,
        confidence,
        desc: stableResult.desc,
        scoreGap: Number(gap.toFixed(2)),
        debug: {
            candidatePhase: best.phase,
            candidateScore: Number(best.score.toFixed(2)),
            stablePhase,
            stableScore: Number(stableResult.score.toFixed(2)),
            secondBestPhase: second.phase,
            secondBestScore: Number(second.score.toFixed(2)),
            topTwoGap: Number(gap.toFixed(2)),
            switchGap: Number(switchGap.toFixed(2)),
            previousStablePhase,
            deepCorrectionRead,
            phasePending,
            pendingPhase: MARKET_CYCLE_STATE.pendingPhase,
            pendingPhaseCount: MARKET_CYCLE_STATE.pendingPhaseCount,
            pendingSinceAt: MARKET_CYCLE_STATE.pendingSinceAt || null,
            scores: scoreMap,
        },
    };
}
function getRecoveryStatus(price, ma200w, perf30d, perf90d) {
    const maDiff = ma200w > 0 ? ((price - ma200w) / ma200w) * 100 : 0;
    if (perf30d <= -6 && perf90d <= -4) {
        return {
            label: "No Recovery",
            note: "Momentum still does not show meaningful recovery evidence across the key horizons.",
        };
    }
    if (perf30d > 0 && perf90d <= 0 && maDiff <= 3) {
        return {
            label: "Early Recovery",
            note: "Shorter-term momentum is improving first, but the broader recovery is not yet fully confirmed.",
        };
    }
    if (perf30d > 6 && perf90d > 12 && maDiff > 5) {
        return {
            label: "Strong Recovery",
            note: "Multiple momentum horizons and structure are aligned positively, which supports a stronger recovery interpretation.",
        };
    }
    if (perf30d > 0 && perf90d > 0 && maDiff > 0) {
        return {
            label: "Improving",
            note: "Momentum and structure are improving together, which strengthens the case for a broader recovery attempt.",
        };
    }
    return {
        label: "Unclear",
        note: "Recovery evidence is mixed and not yet strong enough for a higher-conviction interpretation.",
    };
}
function getPhaseStage(phase, drawdown, price, yearlyHigh, ma200w, perf30d, perf90d, dailyCloses = [], dailyLows = []) {
    const fromHigh = yearlyHigh > 0 ? (yearlyHigh - price) / yearlyHigh : 0;
    const maRatio = ma200w > 0 ? price / ma200w : 1;
    const ddAbs = Math.abs(drawdown);
    if (phase === "Macro Bottom") {
        if (ddAbs < 70 || perf30d < -8 || maRatio < 0.95) {
            return "Early Bottoming";
        }
        return "Established Bottom";
    }
    if (phase === "Second Sell-Off") {
        // Keep the macro phase in Second Sell-Off while allowing the stage to
        // acknowledge an early rebound.  This avoids calling a confirmed
        // bottom after one green candle, but also avoids leaving the market in
        // Late Capitulation after downside momentum has clearly eased.
        const maRecoveryRatio = ma200w > 0 ? price / ma200w : 1;
        const recentLows = Array.isArray(dailyLows) ? dailyLows.slice(-14).filter(Number.isFinite) : [];
        const recentLow = recentLows.length ? Math.min(...recentLows) : null;
        const reboundFromRecentLow = Number.isFinite(recentLow) && recentLow > 0
            ? ((price - recentLow) / recentLow) * 100
            : 0;
        const noNewLow = recentLows.length >= 3
            ? Math.min(...recentLows.slice(-3)) >= recentLow * 0.995
            : false;
        const bottomingAttempt =
            perf30d >= -8 &&
            perf90d < 5 &&
            maRecoveryRatio < 1.05 &&
            reboundFromRecentLow >= 3 &&
            noNewLow;

        if (bottomingAttempt) {
            return "Bottoming Attempt";
        }
        if (perf30d < -10 && fromHigh > 0.35) {
            return "Late Capitulation";
        }
        if (perf30d > -4 && maRatio >= 0.95) {
            return "Selling Pressure Easing";
        }
        return "Early Capitulation";
    }
    if (phase === "Consolidation") {
        if (Math.abs(perf30d) < 3) {
            return "Range Formation";
        }
        return "Pre-Break Move";
    }
    if (phase === "First Sell-Off") {
        if (perf30d < -8 || ddAbs > 35) {
            return "Continuation";
        }
        return "Initial Breakdown";
    }
    if (phase === "Peak") {
        if (perf30d < 0) {
            return "Distribution";
        }
        return "Early Peak";
    }
    return "Neutral";
}
function getPhaseOutlook(phase, recovery, stage, confidence = "Low") {
    const earlyRecovery = recovery === "Early Recovery";
    const improving = earlyRecovery || recovery === "Improving" || recovery === "Strong Recovery";
    const strongRecovery = recovery === "Strong Recovery";
    const confirmedEnough = confidence === "Medium" || confidence === "High";

    if (phase === "Peak") {
        if (stage === "Distribution") {
            return {
                label: "Distribution risk building",
                color: "#ff5c5c",
                note: "The cycle is mature and supply is beginning to dominate demand. This is a risk-management state, not a guaranteed reversal signal.",
            };
        }
        return {
            label: "Late-cycle expansion",
            color: "#f5b942",
            note: "The market remains extended near the cycle peak. New entries require selectivity because upside is becoming less asymmetric.",
        };
    }

    if (phase === "First Sell-Off") {
        if (stage === "Continuation") {
            return {
                label: "Correction continuing",
                color: "#ff5c5c",
                note: "The first sell-off is still carrying downside momentum, so a stable base has not formed yet.",
            };
        }
        if (improving) {
            return {
                label: "Recovery attempt inside correction",
                color: "#f5b942",
                note: "Short-term structure is improving inside the first sell-off, but the broader cycle still needs stabilization before a base can form.",
            };
        }
        return {
            label: "Correction developing",
            color: "#f5b942",
            note: "The market is correcting from the peak. The next important step is stabilization rather than immediate continuation higher.",
        };
    }

    if (phase === "Consolidation") {
        if (stage === "Range Formation") {
            return {
                label: "Base formation",
                color: "#f5b942",
                note: "The market is building a transition range. Direction is not confirmed, so the range should be treated as a process rather than a signal.",
            };
        }
        if (improving || stage === "Pre-Break Move") {
            return {
                label: "Recovery base developing",
                color: "#f5b942",
                note: confirmedEnough && strongRecovery
                    ? "Buyers are rebuilding structure inside the range and a recovery attempt is gaining confirmation, but this is not a confirmed breakout or aggressive accumulation signal."
                    : "Buyers are rebuilding structure inside the range, but the market is still in transition. This is a developing recovery base, not a confirmed breakout or aggressive accumulation signal.",
            };
        }
        return {
            label: "Holding in consolidation",
            color: "#f5b942",
            note: "The market remains range-bound without a confirmed directional transition.",
        };
    }

    if (phase === "Second Sell-Off") {
        if (stage === "Bottoming Attempt") {
            return {
                label: "Bottoming attempt",
                color: "#f5b942",
                note: "Short-term downside pressure is easing and an early base may be developing, but the market remains in the Second Sell-Off and a durable bottom is not confirmed.",
            };
        }
        if (stage === "Late Capitulation") {
            return {
                label: "Capitulation risk",
                color: "#ff5c5c",
                note: "Downside pressure is reaching a late corrective stage. A durable recovery still requires a confirmed reaction and reclaim.",
            };
        }
        if (stage === "Selling Pressure Easing") {
            return {
                label: "Pressure easing — stabilization not confirmed",
                color: "#f5b942",
                note: "Selling pressure is fading, but the market remains in a corrective phase. Stabilization is not yet confirmed and this is not an automatic buy signal.",
            };
        }
        if (improving) {
            return {
                label: "Early stabilization developing",
                color: "#f5b942",
                note: "The second sell-off is showing early signs of stabilization, but the recovery structure is not confirmed and this is not an automatic buy signal.",
            };
        }
        return {
            label: "Downside still developing",
            color: "#ff5c5c",
            note: "The second sell-off remains vulnerable to further weakness before a durable recovery base can form.",
        };
    }

    if (phase === "Macro Bottom") {
        if (stage === "Established Bottom" && strongRecovery) {
            return {
                label: "Reaccumulation after established bottom",
                color: "#f5b942",
                note: "The bottoming structure is established and recovery is broadening. Reaccumulation is developing before a possible expansion, but continuation is not guaranteed.",
            };
        }
        if (stage === "Established Bottom" && improving) {
            return {
                label: "Reaccumulation developing",
                color: "#f5b942",
                note: "The bottoming structure is established and buyers are rebuilding positions, but the next expansion still needs confirmation.",
            };
        }
        if (stage === "Early Bottoming") {
            return {
                label: "Macro bottom forming",
                color: "#f5b942",
                note: "The market is working through a potential macro bottom. Early recovery may appear, but the base is not fully established yet.",
            };
        }
        return {
            label: "Accumulation base developing",
            color: "#f5b942",
            note: "The market is building a base after the sell-off. Recovery and reaccumulation are not confirmed yet.",
        };
    }

    return {
        label: "Transition unclear",
        color: "#f5b942",
        note: "The current phase is not yet supported by a clear directional transition.",
    };
}
function getPhaseReasoning(price, yearlyHigh, ma200w, currentZone, perf30d, perf90d, yearlyLow, drawdown) {
    const fromHighPct = yearlyHigh > 0 ? ((yearlyHigh - price) / yearlyHigh) * 100 : 0;
    const maRatio = ma200w > 0 ? ((price - ma200w) / ma200w) * 100 : 0;
    const range = Number.isFinite(yearlyHigh) && Number.isFinite(yearlyLow) && yearlyHigh > yearlyLow ? yearlyHigh - yearlyLow : null;
    const rangePosition = range && Number.isFinite(price) ? ((price - yearlyLow) / range) * 100 : null;
    const valueContext = getValueContext(currentZone);
    return [
        {
            label: "Drawdown From ATH",
            value: formatPercent(drawdown),
            color: drawdown <= -60 ? "#ff5c5c" : drawdown <= -35 ? "#f5b942" : "#00d09c",
        },
        {
            label: "Range Position",
            value: Number.isFinite(rangePosition) ? `${clamp(rangePosition, 0, 100).toFixed(1)}%` : "—",
            color: "#f5b942",
        },
        {
            label: "From 52W High",
            value: `-${Math.abs(fromHighPct).toFixed(1)}%`,
            color: "#ff5c5c",
        },
        {
            label: "Vs 200W MA",
            value: formatPercent(maRatio),
            color: getPercentColor(maRatio),
        },
        {
            label: "Macro Value Context",
            value: valueContext.label,
            color: valueContext.color,
        },
        {
            label: "30D Momentum",
            value: formatPercent(perf30d),
            color: getPercentColor(perf30d),
        },
        {
            label: "90D Momentum",
            value: formatPercent(perf90d),
            color: getPercentColor(perf90d),
        },
    ];
}
function getPhasePath(phase) {
    if (phase === "Peak") {
        return {
            previous: "Late Expansion",
            current: "Peak",
            next: "First Sell-Off",
        };
    }
    if (phase === "First Sell-Off") {
        return {
            previous: "Peak",
            current: "First Sell-Off",
            next: "Consolidation",
        };
    }
    if (phase === "Consolidation") {
        return {
            previous: "First Sell-Off",
            current: "Consolidation",
            next: "Second Sell-Off or Macro Bottom",
        };
    }
    if (phase === "Second Sell-Off") {
        return {
            previous: "Consolidation",
            current: "Second Sell-Off",
            next: "Macro Bottom",
        };
    }
    return {
        previous: "Second Sell-Off",
        current: "Macro Bottom",
        next: "Post-Bottom Recovery Attempt",
    };
}

function getClosedScenarioKlines(h4Klines, now = Date.now()) {
    if (!Array.isArray(h4Klines)) return [];

    return h4Klines
        .filter((candle) => {
            const open = number(candle?.[1], null);
            const close = number(candle?.[4], null);
            const closeTime = number(candle?.[6], null);

            return (
                Number.isFinite(open) &&
                open > 0 &&
                Number.isFinite(close) &&
                close > 0 &&
                Number.isFinite(closeTime) &&
                closeTime <= now
            );
        })
        .slice(-SCENARIO_4H_WINDOW);
}

function getScenarioCandleEvidence(candle, riskTriggerPrice, recoveryTriggerPrice) {
    const open = number(candle?.[1], null);
    const close = number(candle?.[4], null);

    if (!Number.isFinite(open) || open <= 0 || !Number.isFinite(close) || close <= 0) {
        return 0;
    }

    let levelEvidence = 0;
    if (
        Number.isFinite(riskTriggerPrice) &&
        riskTriggerPrice > 0 &&
        Number.isFinite(recoveryTriggerPrice) &&
        recoveryTriggerPrice > riskTriggerPrice
    ) {
        const normalizedPosition =
            ((close - riskTriggerPrice) / (recoveryTriggerPrice - riskTriggerPrice)) * 2 - 1;
        levelEvidence = clamp(normalizedPosition, -1, 1);
    } else if (Number.isFinite(recoveryTriggerPrice) && recoveryTriggerPrice > 0) {
        levelEvidence = close >= recoveryTriggerPrice ? 1 : -1;
    }

    const bodyChangePct = ((close - open) / open) * 100;
    const directionEvidence = bodyChangePct >= 0.15 ? 1 : bodyChangePct <= -0.15 ? -1 : 0;

    // Trigger location carries most of the weight. Candle direction adds a
    // smaller confirmation layer without letting one large candle dominate.
    return clamp(levelEvidence * 0.8 + directionEvidence * 0.2, -1, 1);
}

function getScenario4hEvidence(h4Klines, riskTriggerPrice, recoveryTriggerPrice, now = Date.now()) {
    const closedKlines = getClosedScenarioKlines(h4Klines, now);
    const lastClosedPrice = closedKlines.length
        ? number(closedKlines[closedKlines.length - 1]?.[4], null)
        : null;

    if (closedKlines.length < SCENARIO_4H_MIN_CANDLES) {
        return {
            probabilityShift: 0,
            sampleSize: closedKlines.length,
            lastClosedPrice,
        };
    }

    const evidenceAverage = average(
        closedKlines.map((candle) =>
            getScenarioCandleEvidence(candle, riskTriggerPrice, recoveryTriggerPrice)
        )
    );

    // With 12 votes bounded to [-1, 1] and a maximum shift of 6, replacing
    // one closed candle can move the displayed probabilities by at most 1pt.
    return {
        probabilityShift: clamp(
            Math.round(evidenceAverage * SCENARIO_MAX_PROBABILITY_SHIFT),
            -SCENARIO_MAX_PROBABILITY_SHIFT,
            SCENARIO_MAX_PROBABILITY_SHIFT
        ),
        sampleSize: closedKlines.length,
        lastClosedPrice,
    };
}

function getDynamicScenarioProbabilities(phase, probabilityShift) {
    const priors = {
        "Second Sell-Off": { base: 55, alternative: 30 },
        "Macro Bottom": { base: 60, alternative: 25 },
        Peak: { base: 58, alternative: 27 },
        Consolidation: { base: 50, alternative: 30 },
        "First Sell-Off": { base: 48, alternative: 32 },
    };

    const prior = priors[phase] || priors["First Sell-Off"];
    const boundedShift = clamp(
        Math.round(number(probabilityShift, 0)),
        -SCENARIO_MAX_PROBABILITY_SHIFT,
        SCENARIO_MAX_PROBABILITY_SHIFT
    );

    // Recovery evidence supports the main Macro Bottom thesis. In the other
    // phases it supports the alternative, more constructive path.
    const baseAdjustment = phase === "Macro Bottom" ? boundedShift : -boundedShift;

    return {
        base: prior.base + baseAdjustment,
        alternative: prior.alternative - baseAdjustment,
    };
}

function getScenarioRecoveryTriggerText(phase, recoveryTriggerPrice, lastClosedPrice, livePrice) {
    const observedPrice = Number.isFinite(lastClosedPrice) ? lastClosedPrice : livePrice;
    const holdingAbove =
        Number.isFinite(observedPrice) &&
        Number.isFinite(recoveryTriggerPrice) &&
        observedPrice >= recoveryTriggerPrice;
    const triggerText = formatMoney(recoveryTriggerPrice);

    if (holdingAbove) {
        if (phase === "Macro Bottom") {
            return `Holding above ${triggerText} - recovery confirmation building`;
        }
        if (phase === "Consolidation") {
            return `Holding above ${triggerText} - breakout confirmation building`;
        }
        return `Holding above ${triggerText} - confirmation building`;
    }

    if (phase === "Macro Bottom") return `Sustained strength above ${triggerText}`;
    if (phase === "Peak") return `Reclaim and hold above ${triggerText}`;
    if (phase === "Consolidation") return `Break above ${triggerText}`;
    return `Back above ${triggerText}`;
}

function getScenarioRiskTriggerText(phase, riskTriggerPrice, lastClosedPrice) {
    if (phase === "Peak") return "Failed upside continuation";

    const triggerText = formatMoney(riskTriggerPrice);
    const holdingBelow =
        Number.isFinite(lastClosedPrice) &&
        Number.isFinite(riskTriggerPrice) &&
        lastClosedPrice <= riskTriggerPrice;

    if (holdingBelow) {
        return `Holding below ${triggerText} - risk confirmation building`;
    }

    if (phase === "Macro Bottom") return `Clean loss of ${triggerText}`;
    if (phase === "Consolidation") return `Break below ${triggerText}`;
    return `Below ${triggerText}`;
}

function getScenarioEngine(phase, currentZone, price, ma200w, safeZoneUpper, strongValueUpper, h4Klines) {
    const riskLevelPrice = Math.min(ma200w * 0.98, safeZoneUpper * 0.99);
    const recoveryTriggerPrice = ma200w > 0 ? ma200w * 1.08 : price * 1.05;
    const secondSellOffRiskPrice =
        Number.isFinite(strongValueUpper) && strongValueUpper > 0
            ? strongValueUpper
            : riskLevelPrice;
    const scenarioRiskPrice = phase === "Second Sell-Off"
        ? secondSellOffRiskPrice
        : riskLevelPrice;
    const scenarioEvidence = getScenario4hEvidence(
        h4Klines,
        scenarioRiskPrice,
        recoveryTriggerPrice
    );
    const probabilities = getDynamicScenarioProbabilities(
        phase,
        scenarioEvidence.probabilityShift
    );
    const recoveryTrigger = getScenarioRecoveryTriggerText(
        phase,
        recoveryTriggerPrice,
        scenarioEvidence.lastClosedPrice,
        price
    );
    const riskTrigger = getScenarioRiskTriggerText(
        phase,
        scenarioRiskPrice,
        scenarioEvidence.lastClosedPrice
    );

    if (phase === "Second Sell-Off") {
        return {
            baseProbability: `${probabilities.base}%`,
            baseScenario: "BTC may still move lower or remain unstable before a more durable recovery attempt can develop.",
            altProbability: `${probabilities.alternative}%`,
            altScenario: "Selling pressure may fade earlier than expected, allowing the market to transition into accumulation sooner.",
            riskTrigger,
            recoveryTrigger,
        };
    }
    if (phase === "Macro Bottom") {
        return {
            baseProbability: `${probabilities.base}%`,
            baseScenario: "BTC may spend time building a macro bottom through accumulation before a new expansion phase starts.",
            altProbability: `${probabilities.alternative}%`,
            altScenario: "Instead of immediate recovery, BTC may remain range-bound for longer while bottom-building continues.",
            riskTrigger,
            recoveryTrigger,
        };
    }
    if (phase === "Peak") {
        return {
            baseProbability: `${probabilities.base}%`,
            baseScenario: "BTC is more vulnerable to distribution and a broader corrective phase than to easy continuation from here.",
            altProbability: `${probabilities.alternative}%`,
            altScenario: "Momentum may stay stronger for longer before the larger correction begins.",
            riskTrigger,
            recoveryTrigger,
        };
    }
    if (phase === "Consolidation") {
        return {
            baseProbability: `${probabilities.base}%`,
            baseScenario: "BTC is likely building a transition range before choosing either renewed weakness or more constructive recovery.",
            altProbability: `${probabilities.alternative}%`,
            altScenario: currentZone === "Accumulation Zone"
                ? "If support continues to hold, consolidation may resolve into re-accumulation."
                : "If buyers strengthen, consolidation may resolve upward rather than into another sell-off leg.",
            riskTrigger,
            recoveryTrigger,
        };
    }
    return {
        baseProbability: `${probabilities.base}%`,
        baseScenario: "BTC remains vulnerable to further correction before a clearer consolidation phase can stabilize the structure.",
        altProbability: `${probabilities.alternative}%`,
        altScenario: "If downside momentum fades, the market may transition sideways before a stronger recovery attempt develops.",
        riskTrigger,
        recoveryTrigger,
    };
}
function getInvestorStance(phase, currentZone, recoveryLabel, perf30d, phaseStage = "—") {
    const inValueZone = currentZone === "Deep Value Zone" || currentZone === "Accumulation Zone";
    const deepValue = currentZone === "Deep Value Zone";
    const improving = recoveryLabel === "Improving" || recoveryLabel === "Strong Recovery";
    const weakMomentum = Number.isFinite(Number(perf30d)) && Number(perf30d) < -12;

    if (phase === "Macro Bottom") {
        const strongRecovery = recoveryLabel === "Strong Recovery";

        return {
            headline: strongRecovery
                ? "Early Expansion Positioning"
                : "Active Accumulation",
            aggression: strongRecovery ? "High" : "Moderate",
            deployment: "Gradual but active",
            strategy: strongRecovery
                ? "Scale into strength selectively"
                : "Build exposure gradually",
            riskApproach: "Controlled",
            note: "Investors can increase exposure as macro value and structure improve, while still avoiding oversized entries or chasing short-term strength.",
        };
    }

    if (phase === "Second Sell-Off") {
        if (inValueZone && improving && !weakMomentum) {
            return {
                headline: deepValue ? "Value Accumulation" : "Selective Accumulation",
                aggression: deepValue ? "Moderate" : "Low–Moderate",
                deployment: "Staged",
                strategy: "Build in tranches",
                riskApproach: "Defined",
                note: "The deeper sell-off has improved long-term asymmetry, but entries should still be split into tranches and confirmed by support rather than treated as a confirmed recovery.",
            };
        }

        if (weakMomentum || recoveryLabel === "No Recovery" || !inValueZone) {
            return {
                headline: "Wait for Stabilization",
                aggression: "Very Low",
                deployment: "Reserve capital",
                strategy: "Wait for support reclaim",
                riskApproach: "Strict discipline",
                note: "The second sell-off is not automatically an entry signal. Preserve capital until price shows a durable reaction and the downside momentum begins to fade.",
            };
        }

        return {
            headline: "Selective Positioning",
            aggression: perf30d < -5 ? "Very Low" : "Low",
            deployment: "Highly selective",
            strategy: "Add only after stabilization",
            riskApproach: "Strict discipline",
            note: "The second sell-off can offer better asymmetry than a neutral range, but new exposure should remain small and depend on visible stabilization rather than price alone.",
        };
    }

    if (phase === "Peak") {
        return {
            headline: "Reduce Risk",
            aggression: "Low",
            deployment: "Defensive",
            strategy: "Protect capital",
            riskApproach: "Reduce exposure",
            note: "Asymmetry weakens near peaks, so capital protection often matters more than forcing new upside entries.",
        };
    }

    if (phase === "Consolidation") {
        if (inValueZone && improving) {
            return {
                headline: "Selective Accumulation",
                aggression: "Low–Moderate",
                deployment: "Staged",
                strategy: phaseStage === "Pre-Break Move" ? "Build before confirmation" : "Build carefully",
                riskApproach: "Flexible",
                note: "The range is improving and value is becoming more constructive, but consolidation can still produce false breaks. Keep entries staged and leave room for a deeper test.",
            };
        }

        if (currentZone === "Fair Value Zone" && improving) {
            return {
                headline: "Patient Positioning",
                aggression: "Low",
                deployment: "Patient",
                strategy: "Wait for better asymmetry",
                riskApproach: "Flexible",
                note: "Recovery is improving, but price is still closer to fair value than deep value. Patience keeps the risk/reward cleaner while the range resolves.",
            };
        }

        return {
            headline: "Wait & Observe",
            aggression: "Low",
            deployment: "Patient",
            strategy: "Wait for directional confirmation",
            riskApproach: "Flexible",
            note: "Markets often fake direction during consolidation, so patient positioning usually beats emotional conviction until value or structure improves.",
        };
    }

    return {
        headline: "Measured Caution",
        aggression: "Low",
        deployment: "Selective",
        strategy: "Avoid forced entries",
        riskApproach: "Balanced",
        note: "Early post-peak structures still require patience because the market can remain vulnerable before deeper value is reached.",
    };
}
function getIntelligenceLink(phase, currentZone) {
    if (phase === "Macro Bottom" ||
        currentZone === "Deep Value Zone" ||
        currentZone === "Accumulation Zone") {
        return [
            "Confirm that Risk Level is not deteriorating.",
            "Check whether Investor Attractiveness stays strong.",
            "Watch if Investor Bias starts leaning toward accumulation.",
        ];
    }
    if (phase === "Peak" ||
        currentZone === "Premium Zone" ||
        currentZone === "Overheated Zone") {
        return [
            "Confirm whether Risk Level is rising.",
            "Check if Investor Attractiveness is weakening.",
            "Watch if Investor Bias deteriorates toward distribution.",
        ];
    }
    return [
        "Use Risk Level to confirm if structure is improving or worsening.",
        "Use Investor Attractiveness to check if asymmetry is becoming stronger.",
        "Use Investor Bias to confirm whether participation quality is improving.",
    ];
}
function getSignalInterpretation(phase, recoveryLabel, currentZone) {
    if (phase === "Macro Bottom") {
        return {
            title: "How to read this signal",
            body: "The model currently leans toward a macro bottoming environment. This does not mean BTC cannot move lower from here. It means the current mix of drawdown, long-term value, structure, and positioning suggests the market is entering an area where macro bottoms tend to form.",
        };
    }
    if (phase === "Second Sell-Off") {
        return {
            title: "How to read this signal",
            body: "The model currently leans toward a second sell-off phase. This does not mean the decline must continue immediately, but it suggests downside pressure still looks more relevant than a confirmed recovery.",
        };
    }
    if (phase === "Peak") {
        return {
            title: "How to read this signal",
            body: "The model currently leans toward a peak or late-cycle environment. This does not mean BTC cannot go higher, but it suggests upside asymmetry is weakening while distribution risk becomes more important.",
        };
    }
    if (phase === "Consolidation") {
        return {
            title: "How to read this signal",
            body: "The model currently leans toward consolidation. This does not mean the market has chosen direction yet. It means current conditions are mixed and the structure still needs stronger confirmation.",
        };
    }
    return {
        title: "How to read this signal",
        body: recoveryLabel === "Improving" || recoveryLabel === "Strong Recovery"
            ? "The model currently sees early improvement developing after deeper weakness. This does not mean a new expansion is already confirmed, but it does mean the balance of evidence is improving."
            : `The model currently reads the market as ${currentZone.toLowerCase()} with mixed follow-through. This does not mean the current view cannot change quickly if momentum or structure shifts.`,
    };
}


function buildMarketCyclePayload(data) {
  const price = number(data?.price, null);
  const yearlyHigh = number(data?.yearlyHigh, null);
  const yearlyLow = number(data?.yearlyLow, null);
  const ath = number(data?.ath, null);
  const drawdown = number(data?.drawdown, null);
  const ma200w = number(data?.ma200w, null);
  const deepValueUpper = number(data?.deepValueUpper, null);
  const accumulationUpper = number(data?.accumulationUpper, null);
  const fairValueUpper = number(data?.fairValueUpper, null);
  const premiumUpper = number(data?.premiumUpper, null);
  const safeZoneUpper = number(data?.safeZoneUpper, null);
  const strongValueUpper = number(data?.strongValueUpper, null);
  const perf30d = number(data?.perf30d, null);
  const perf90d = number(data?.perf90d, null);
  const dailyCloses = Array.isArray(data?.dailyCloses) ? data.dailyCloses : [];
  const dailyLows = Array.isArray(data?.dailyLows) ? data.dailyLows : [];

  if (
    !Number.isFinite(price) ||
    !Number.isFinite(yearlyHigh) ||
    !Number.isFinite(yearlyLow) ||
    !Number.isFinite(ma200w) ||
    !Number.isFinite(deepValueUpper) ||
    !Number.isFinite(accumulationUpper) ||
    !Number.isFinite(fairValueUpper) ||
    !Number.isFinite(premiumUpper) ||
    !Number.isFinite(perf30d) ||
    !Number.isFinite(perf90d)
  ) {
    return {
      currentZone: "—",
      valueContext: { label: "—", color: "#f5b942" },
      cyclePhase: { phase: "—", confidence: "—", desc: "Market cycle data is temporarily unavailable.", scoreGap: null },
      recoveryStatus: { label: "—", note: "Recovery data is temporarily unavailable." },
      phaseStage: "—",
      phaseReasoning: [],
      phasePath: { previous: "—", current: "—", next: "—" },
      scenario: {
        baseProbability: "—",
        baseScenario: "Scenario data is temporarily unavailable.",
        altProbability: "—",
        altScenario: "Alternative scenario data is temporarily unavailable.",
        riskTrigger: "—",
        recoveryTrigger: "—",
      },
      stance: {
        headline: "—",
        aggression: "—",
        deployment: "—",
        strategy: "—",
        riskApproach: "—",
        note: "Investor stance is temporarily unavailable.",
      },
      intelligenceLink: [],
      signalInterpretation: { title: "How to read this signal", body: "Market signal data is temporarily unavailable." },
      cycleMapPhases: ["Peak", "First Sell-Off", "Consolidation", "Second Sell-Off", "Macro Bottom"],
    };
  }

  const currentZone = getCurrentZone(price, deepValueUpper, accumulationUpper, fairValueUpper, premiumUpper);
  const valueContext = getValueContext(currentZone);
  const cyclePhase = getCyclePhase(
    price,
    yearlyHigh,
    yearlyLow,
    ath,
    drawdown,
    ma200w,
    currentZone,
    perf30d,
    perf90d,
    dailyCloses,
    dailyLows
  );
  const recoveryStatus = getRecoveryStatus(price, ma200w, perf30d, perf90d);
  const phaseStage = getPhaseStage(
    cyclePhase.phase,
    drawdown,
    price,
    yearlyHigh,
    ma200w,
    perf30d,
    perf90d,
    dailyCloses,
    dailyLows
  );
  const phaseOutlook = getPhaseOutlook(
    cyclePhase.phase,
    recoveryStatus.label,
    phaseStage,
    cyclePhase.confidence
  );
  const phaseReasoning = getPhaseReasoning(price, yearlyHigh, ma200w, currentZone, perf30d, perf90d, yearlyLow, drawdown);
  const phasePath = getPhasePath(cyclePhase.phase);
  const scenario = getScenarioEngine(
    cyclePhase.phase,
    currentZone,
    price,
    ma200w,
    safeZoneUpper,
    strongValueUpper,
    data?.h4Klines
  );
  const stance = getInvestorStance(
    cyclePhase.phase,
    currentZone,
    recoveryStatus.label,
    perf30d,
    phaseStage
  );
  const intelligenceLink = getIntelligenceLink(cyclePhase.phase, currentZone);
  const signalInterpretation = getSignalInterpretation(cyclePhase.phase, recoveryStatus.label, currentZone);

  return {
    currentZone,
    valueContext,
    cyclePhase,
    recoveryStatus,
    phaseStage,
    phaseOutlook,
    phaseReasoning,
    phasePath,
    scenario,
    stance,
    intelligenceLink,
    signalInterpretation,
    cycleMapPhases: ["Peak", "First Sell-Off", "Consolidation", "Second Sell-Off", "Macro Bottom"],
  };
}

async function getDashboardPayload() {
  const [tickerResult, globalDataResult, fearGreedResult] = await Promise.allSettled([
    fetchBinanceTicker24h(),
    fetchCoinGeckoGlobal(),
    fetchFearGreed(),
  ]);
  
  const ticker = tickerResult.status === "fulfilled" ? tickerResult.value : null;
const globalData = globalDataResult.status === "fulfilled" ? globalDataResult.value : null;
const fearGreed = fearGreedResult.status === "fulfilled" ? fearGreedResult.value : null;

  const dataHealth = getDataHealth([
  {
    name: "ticker",
    status: ticker ? "live" : "missing",
  },
  {
    name: "globalData",
    status: globalData ? "live" : "missing",
  },
  {
    name: "fearGreed",
    status: fearGreed ? "live" : "missing",
  },
]);

  const fear = fearGreed?.data?.[0] || {};
  const dominance = number(globalData?.data?.market_cap_percentage?.btc);
  const marketCapChange24h = number(
    globalData?.data?.market_cap_change_percentage_24h_usd ??
    globalData?.data?.market_cap_change_24h ??
    0
  );
  const btcFlow24hUsd = calculateBtcCapitalFlow24hUsd(ticker);

  return {
    symbol: "BTCUSDT",
    price: number(ticker?.lastPrice),
    change24hPct: number(ticker?.priceChangePercent),
    high24h: number(ticker?.highPrice),
    low24h: number(ticker?.lowPrice),
    quoteVolume24h: number(ticker?.quoteVolume),
    bidPrice: number(ticker?.bidPrice),
    askPrice: number(ticker?.askPrice),
    updatedAt: new Date().toISOString(),
    dataHealth,
    dominanceBtcPct: dominance,
    marketCapChange24h,
    btcFlow24hUsd,
    fearGreed: {
      value: number(fear?.value),
      classification: fear?.value_classification || "Unknown",
      source: "Alternative.me",
    },
    sources: {
      market: ["Binance", "CoinGecko"],
      sentiment: ["Alternative.me"],
    },
  };
}

async function getMarketDataPayload() {
  const [tickerResult, klinesResult, globalDataResult, fearGreedResult, h4Result, weeklyResult] = await Promise.allSettled([
    fetchBinanceTicker24h(),
    // Reuse the larger daily snapshot already required by Market Advanced;
    // downstream calculations slice the history they need locally.
    fetchBinanceKlinesDaily(400),
    fetchCoinGeckoGlobal(),
    fetchFearGreed(),
    fetchBinanceKlines4h(180),
    fetchBinanceKlinesWeekly(260),
  ]);

  const ticker = tickerResult.status === "fulfilled" ? tickerResult.value : null;
const klines = klinesResult.status === "fulfilled" ? klinesResult.value : null;
const globalData = globalDataResult.status === "fulfilled" ? globalDataResult.value : null;
const fearGreed = fearGreedResult.status === "fulfilled" ? fearGreedResult.value : null;
const h4Klines = h4Result.status === "fulfilled" && Array.isArray(h4Result.value) ? h4Result.value : [];
const weeklyKlines = weeklyResult.status === "fulfilled" && Array.isArray(weeklyResult.value) ? weeklyResult.value : [];

const dataHealth = getDataHealth([
  {
    name: "ticker",
    status: ticker ? "live" : "missing",
  },
  {
    name: "dailyKlines",
    status: Array.isArray(klines) && klines.length >= 90 ? "live" : "missing",
  },
  {
    name: "globalData",
    status: globalData ? "live" : "missing",
  },
  {
    name: "fearGreed",
    status: fearGreed ? "live" : "missing",
  },
  {
    name: "h4Klines",
    status: h4Klines.length >= 6 ? "live" : "missing",
  },
  {
    name: "weeklyKlines",
    status: weeklyKlines.length >= 52 ? "live" : "missing",
  },
]);

  const price = number(ticker?.lastPrice);
  const fear = fearGreed?.data?.[0] || {};
  const dominance = number(globalData?.data?.market_cap_percentage?.btc);
  const marketCapUsd = number(globalData?.data?.total_market_cap?.usd);
  const volume24hUsd = number(globalData?.data?.total_volume?.usd);
  const marketCapChange24h = number(
    globalData?.data?.market_cap_change_percentage_24h_usd ??
    globalData?.data?.market_cap_change_24h ??
    0
  );
  const btcFlow24hUsd = calculateBtcCapitalFlow24hUsd(ticker);

  const k7 = getSlice(klines, 7);
  const k14 = getSlice(klines, 14);
  const k30 = getSlice(klines, 30);
  const k90 = getSlice(klines, 90);

  const high7d = getHigh(k7);
  const low7d = getLow(k7);
  const high14d = getHigh(k14);
  const low14d = getLow(k14);
  const high30d = getHigh(k30);
  const low30d = getLow(k30);
  const high90d = getHigh(k90);
  const low90d = getLow(k90);

  const close7dAgo = getClose(klines, 8);
  const close30dAgo = getClose(klines, 31);
  const close90dAgo = getClose(klines, 91);

  const perf7d = percentChange(price, close7dAgo);
  const perf30d = percentChange(price, close30dAgo);
  const perf90d = percentChange(price, close90dAgo);

  const atr14Pct = calculateAtrPercent(klines, 14);
  const atr30Pct = calculateAtrPercent(klines, 30);

  const rangePos30 = calculateRangePosition(price, high30d, low30d);
  const rangePos90 = calculateRangePosition(price, high90d, low90d);

  const recentHighCandidates = [high7d, high14d, high30d].filter((level) => level > price);
  const recentLowCandidates = [low7d, low14d, low30d].filter((level) => level < price);

  const nearTermHigh = recentHighCandidates.length ? Math.min(...recentHighCandidates) : high7d;
  const nearTermLow = recentLowCandidates.length ? Math.max(...recentLowCandidates) : low7d;

  const h4Highs = h4Klines.map((candle) => number(candle[2], null)).filter((value) => Number.isFinite(value) && value > 0);
  const h4Lows = h4Klines.map((candle) => number(candle[3], null)).filter((value) => Number.isFinite(value) && value > 0);
  const dcaNearTermHigh = maxOf(h4Highs.slice(-18)) ?? nearTermHigh;
  const dcaNearTermLow = minOf(h4Lows.slice(-18)) ?? nearTermLow;

  const volRatio = calculateVolumeRatio(klines);

  const dashboardMetrics = {
    price,
    change24h: number(ticker?.priceChangePercent),
    high24h: number(ticker?.highPrice),
    low24h: number(ticker?.lowPrice),
    high30d,
    low30d,
    high90d,
    low90d,
    close7d: close7dAgo,
    perf7d,
    perf30d,
    perf90d,
    atr14Pct,
    atr30Pct,
    volRatio,
    fearGreed: {
      value: number(fear?.value),
      classification: fear?.value_classification || "Unknown",
    },
    btcFlow24hUsd,
    dataHealth,
  };

  const finalInvestorSignal = buildDashboardFinalSignal(dashboardMetrics);
  const marketClarity = buildDashboardMarketClarity(finalInvestorSignal);
  const dcaLadder = buildLiquidityLadder(
    price,
    high7d,
    low7d,
    high14d,
    low14d,
    high30d,
    low30d,
    high90d,
    low90d,
    dcaNearTermHigh,
    dcaNearTermLow,
    atr14Pct
  );
  const dcaPressure = getPressureResult(
    dcaLadder.above[0]?.distancePct ?? 999,
    dcaLadder.below[0]?.distancePct ?? 999,
    perf7d,
    perf30d,
    rangePos30
  );
  const dcaTraps = getTrapEngine(perf7d, perf30d, rangePos30, atr14Pct);
  const dcaOpportunity = buildDcaOpportunity({
    price,
    ladder: dcaLadder,
    pressure: dcaPressure,
    traps: dcaTraps,
    h4Klines,
    weeklyKlines,
    atr14Pct,
    rangePos30,
    perf7d,
    perf30d,
  });

  return {
    symbol: "BTCUSDT",
    price,
    change24hPct: number(ticker?.priceChangePercent),
    high24h: number(ticker?.highPrice),
    low24h: number(ticker?.lowPrice),
    quoteVolume24h: number(ticker?.quoteVolume),
    bidPrice: number(ticker?.bidPrice),
    askPrice: number(ticker?.askPrice),
    updatedAt: new Date().toISOString(),
    dataHealth,
    finalInvestorSignal,
    marketClarity,
    dcaOpportunity,

    fearGreed: {
      value: number(fear?.value),
      classification: fear?.value_classification || "Unknown",
      source: "Alternative.me",
    },

    dominanceBtcPct: dominance,
    marketCapChange24h,
    btcFlow24hUsd,
    marketCapUsd,
    volume24hUsd,
    volRatio,

    high7d,
    low7d,
    high14d,
    low14d,
    high30d,
    low30d,
    high90d,
    low90d,
    close7d: close7dAgo,

    perf7d,
    perf30d,
    perf90d,

    atr14Pct,
    atr30Pct,
    rangePos30,
    rangePos90,

    nearTermHigh,
    nearTermLow,
    shortVolatilityPct: atr14Pct,

    sources: {
      market: ["Binance", "CoinGecko"],
      sentiment: ["Alternative.me"],
    },
  };
}


// Order Flow screen logic moved from frontend. Keep this backend-driven.
function ofFormatPercent(value) {
  if (!Number.isFinite(value)) return "—";
  return `${value >= 0 ? "+" : ""}${value.toFixed(2)}%`;
}

function ofBadgeColor(label) {
  const blue = [
    "Upside Pull",
    "Demand-Dominant",
    "Constructive",
    "Supportive",
    "Accumulation",
    "Markup",
    "Improving",
    "Strengthening",
    "Constructive Flow",
    "Short squeeze risk",
    "Recovery-aligned",
    "Market-supportive",
    "Buyers",
    "Lower Range",
  ];
  const orange = [
    "Downside Pull",
    "Supply-Dominant",
    "Risk-Off",
    "Fragile",
    "Markdown",
    "Distribution",
    "Weakening",
    "Deteriorating",
    "High",
    "Mature",
    "Fragile Flow",
    "Crowded upside",
    "Wait for cleaner reset",
    "Sell-off aligned",
    "Risk-sensitive",
    "Sellers",
    "Upper Range",
  ];
  const neutral = [
    "Balanced Pull",
    "Balanced",
    "Mixed",
    "Low",
    "Medium",
    "Building",
    "Open Space Above",
    "Open Space Below",
    "Compressed Above",
    "Compressed Below",
    "Neutral",
    "Mid Range",
    "Mixed Flow",
    "Stay selective",
    "Needs broader confirmation",
    "Developing",
    "Early",
    "Contracting",
    "Stable",
    "Expanding",
  ];
  if (blue.includes(label)) return "#4da3ff";
  if (orange.includes(label)) return "#ff8a00";
  if (neutral.includes(label)) return "#a8b3c7";
  return "#a8b3c7";
}

function getDensityLabel(distancePct, atr14Pct) {
  if (distancePct <= atr14Pct * 0.9) return "High";
  if (distancePct <= atr14Pct * 1.8) return "Medium";
  return "Low";
}

function dedupeLevels(levels) {
  const sorted = [...levels].filter((v) => Number.isFinite(v) && v > 0).sort((a, b) => a - b);
  const out = [];
  for (const level of sorted) {
    if (!out.length) { out.push(level); continue; }
    const last = out[out.length - 1];
    const diffPct = last > 0 ? Math.abs((level - last) / last) * 100 : 0;
    if (diffPct > 0.35) out.push(level);
  }
  return out;
}

function buildLiquidityLadder(price, high7d, low7d, high14d, low14d, high30d, low30d, high90d, low90d, nearTermHigh, nearTermLow, atr14Pct) {
  if (!Number.isFinite(price) || price <= 0) {
    return { above: [], below: [], structureLabel: "Balanced", structureNote: "Liquidity data is incomplete, so nearby route context is limited right now.", bias: "Mixed", reactionRisk: "Medium" };
  }
  const safeAtr = Number.isFinite(atr14Pct) && atr14Pct > 0 ? atr14Pct : 2.5;
  const rawAbove = dedupeLevels([nearTermHigh, high7d, high14d, high30d, high90d].filter((level) => level > price)).sort((a, b) => a - b);
  const rawBelow = dedupeLevels([nearTermLow, low7d, low14d, low30d, low90d].filter((level) => level < price)).sort((a, b) => b - a);
  const minimumStepPct = Math.max(safeAtr * 1.35, 3.5);
  while (rawAbove.length < 3) { const last = rawAbove[rawAbove.length - 1] ?? price; rawAbove.push(last * (1 + minimumStepPct / 100)); }
  while (rawBelow.length < 3) { const last = rawBelow[rawBelow.length - 1] ?? price; rawBelow.push(Math.max(last * (1 - minimumStepPct / 100), price * 0.5)); }
  const above = rawAbove.slice(0, 3).map((level, index) => {
    const distancePct = ((level - price) / price) * 100;
    return { label: index === 0 ? "Nearest" : index === 1 ? "Next Cluster" : "Major Cluster", level, distancePct, density: getDensityLabel(distancePct, safeAtr) };
  });
  const below = rawBelow.slice(0, 3).map((level, index) => {
    const distancePct = ((price - level) / price) * 100;
    return { label: index === 0 ? "Nearest" : index === 1 ? "Next Cluster" : "Major Cluster", level, distancePct, density: getDensityLabel(distancePct, safeAtr) };
  });
  const nearestAbove = above[0]?.distancePct ?? 999;
  const nearestBelow = below[0]?.distancePct ?? 999;
  let structureLabel = "Balanced";
  let structureNote = "Liquidity looks relatively balanced on both sides, so the market may stay rotational until one side becomes more actionable.";
  let bias = "Mixed";
  let reactionRisk = "Medium";
  if (nearestAbove < nearestBelow * 0.72) { structureLabel = "Open Space Above"; structureNote = "Upside liquidity is more actionable than downside liquidity. This often creates a cleaner path for a liquidity push upward before the market meets stronger reaction zones."; bias = "Supportive"; reactionRisk = "Medium"; }
  else if (nearestBelow < nearestAbove * 0.72) { structureLabel = "Open Space Below"; structureNote = "Downside liquidity is more actionable than upside liquidity. This often creates a cleaner path for a lower sweep before stronger support or absorption becomes relevant."; bias = "Risk-Off"; reactionRisk = "High"; }
  else if (above[0]?.density === "High" && below[0]?.density !== "High") { structureLabel = "Compressed Above"; structureNote = "The nearest actionable liquidity is concentrated above current price. That can pull the market upward first, but it can also create faster rejection risk once reached."; bias = "Constructive"; reactionRisk = "High"; }
  else if (below[0]?.density === "High" && above[0]?.density !== "High") { structureLabel = "Compressed Below"; structureNote = "The nearest actionable liquidity is concentrated below current price. That can pull the market downward first, but it can also set up a local reaction after the sweep."; bias = "Fragile"; reactionRisk = "High"; }
  return { above, below, structureLabel, structureNote, bias, reactionRisk };
}

function getPressureResult(upsideDistance, downsideDistance, perf7d, perf30d, rangePos30) {
  let upsideScore = 0;
  let downsideScore = 0;
  upsideScore += upsideDistance < downsideDistance ? 2.2 : 0.8;
  upsideScore += perf7d > 0 ? 1.2 : 0;
  upsideScore += perf30d > 0 ? 1.4 : 0;
  upsideScore += rangePos30 > 52 ? 1 : 0;
  downsideScore += downsideDistance < upsideDistance ? 2.2 : 0.8;
  downsideScore += perf7d < 0 ? 1.2 : 0;
  downsideScore += perf30d < 0 ? 1.4 : 0;
  downsideScore += rangePos30 < 48 ? 1 : 0;
  const diff = upsideScore - downsideScore;
  if (diff > 1.4) return { label: "Upside Pull", bias: "Demand-Dominant", score: diff, note: "The nearest and more actionable liquidity looks skewed upward, which suggests price may still be drawn toward overhead liquidity first." };
  if (diff < -1.4) return { label: "Downside Pull", bias: "Supply-Dominant", score: Math.abs(diff), note: "The nearest and more actionable liquidity looks skewed downward, which suggests the market may still be vulnerable to lower-side sweeps first." };
  return { label: "Balanced Pull", bias: "Mixed", score: Math.abs(diff), note: "Liquidity attraction looks mixed rather than strongly one-sided, so the market may stay rotational until stronger pressure appears." };
}

function getTrapEngine(perf7d, perf30d, rangePos30, shortVolatilityPct) {
  let longTrap = "Low";
  let shortTrap = "Low";
  let crowdedSide = "Balanced";
  let note = "Trap pressure currently looks balanced, which means neither side appears severely overcrowded.";

  if (rangePos30 > 72 && perf30d > 6 && perf7d < 0) {
    longTrap = "High";
    shortTrap = "Low";
    crowdedSide = "Buyers";
    note = "The market is elevated in range position, but shorter momentum is already fading. That often increases the risk of a long-side trap.";
  } else if (rangePos30 > 62 && perf30d > 4) {
    longTrap = "Medium";
    crowdedSide = "Buyers";
  }

  if (rangePos30 < 32 && perf30d < -6 && perf7d > 0) {
    shortTrap = "High";
    if (longTrap !== "High") longTrap = "Low";
    crowdedSide = "Sellers";
    note = "The market is depressed in range position, but shorter momentum is trying to improve. That often increases the risk of a short-side trap.";
  } else if (rangePos30 < 40 && perf30d < -4) {
    shortTrap = "Medium";
    if (crowdedSide === "Balanced") crowdedSide = "Sellers";
  }

  if (shortVolatilityPct > 4.5 && longTrap === "Low" && shortTrap === "Low") {
    crowdedSide = "Balanced";
    note = "Volatility is elevated, so even without a clear crowding signal, fast squeeze risk remains relevant on both sides.";
  }

  const longTrapNote =
    longTrap === "High"
      ? "Late buyers are at clear risk here."
      : longTrap === "Medium"
        ? "Some risk to late buyers is building."
        : "No strong risk to late buyers right now.";

  const shortTrapNote =
    shortTrap === "High"
      ? "Aggressive shorts are at clear risk here."
      : shortTrap === "Medium"
        ? "Some risk to aggressive shorts is building."
        : "No strong pressure on aggressive shorts right now.";

  const crowdedSideNote =
    crowdedSide === "Buyers"
      ? "Buyers look more crowded right now."
      : crowdedSide === "Sellers"
        ? "Sellers look more crowded right now."
        : "Positioning looks balanced right now.";

  return {
    longTrap,
    shortTrap,
    crowdedSide,
    longTrapNote,
    shortTrapNote,
    crowdedSideNote,
    note,
  };
}

function getStructuralDcaSupport(h4Klines, price, atr14Pct, fallbackLevel) {
  const safeAtr = Number.isFinite(atr14Pct) && atr14Pct > 0 ? atr14Pct : 2.5;
  // Do not accept a level that is only a few dollars below live price. The
  // support must be meaningfully lower than price; otherwise every small tick
  // can turn a nearby candle body into a new "support" zone.
  const minimumStructuralGapPct = Math.max(
    DCA_MIN_MEANINGFUL_SUPPORT_GAP_PCT,
    safeAtr * 0.35
  );
  const validFallback = Number.isFinite(fallbackLevel) &&
    fallbackLevel < price * (1 - minimumStructuralGapPct / 100) &&
    fallbackLevel >= price * (1 - DCA_MAX_LOCAL_SUPPORT_DISTANCE_PCT / 100)
    ? fallbackLevel
    : null;
  const previousLevel = DCA_STATE.stableSupportLevel;

  if (!Array.isArray(h4Klines) || !h4Klines.length || !Number.isFinite(price) || price <= 0) {
    // A stale/failed candle fetch must never resurrect an expired persisted
    // anchor through the liquidity fallback.
    if (Number.isFinite(previousLevel) && isDcaAnchorExpired(price, previousLevel) &&
        !hasRecentDcaSupportReclaim(h4Klines, previousLevel, price, atr14Pct)) {
      DCA_STATE.stableSupportLevel = null;
      DCA_STATE.stableSupportAnchorPrice = null;
      return null;
    }
    if (validFallback) {
      DCA_STATE.stableSupportLevel = validFallback;
      DCA_STATE.stableSupportAnchorPrice = price;
    }
    return validFallback;
  }

  // Use completed 4H candles and candle bodies for the anchor. A wick can
  // create a liquidity sweep, but it should not immediately redefine support.
  const candles = h4Klines.slice(-49, -1).map((candle, index) => ({
    index,
    open: number(candle[1], null),
    high: number(candle[2], null),
    low: number(candle[3], null),
    close: number(candle[4], null),
  })).filter((candle) => [candle.open, candle.high, candle.low, candle.close].every((value) => Number.isFinite(value) && value > 0));

  if (candles.length < 5) {
    // Do not let an incomplete candle snapshot revive an expired support.
    if (Number.isFinite(previousLevel) && isDcaAnchorExpired(price, previousLevel) &&
        !hasRecentDcaSupportReclaim(h4Klines, previousLevel, price, atr14Pct)) {
      DCA_STATE.stableSupportLevel = null;
      DCA_STATE.stableSupportAnchorPrice = null;
      return null;
    }
    return validFallback;
  }

  const clusterTolerancePct = Math.max(safeAtr * 0.35, 0.6);
  const touchTolerancePct = Math.max(safeAtr * 0.45, 0.9);
  const candidates = [];

  for (let index = 2; index < candles.length - 2; index += 1) {
    const candle = candles[index];
    const bodyLow = Math.min(candle.open, candle.close);
    const left = Math.min(candles[index - 1].open, candles[index - 1].close);
    const right = Math.min(candles[index + 1].open, candles[index + 1].close);
    if (
      bodyLow >= price * (1 - minimumStructuralGapPct / 100) ||
      bodyLow < price * (1 - DCA_MAX_LOCAL_SUPPORT_DISTANCE_PCT / 100) ||
      bodyLow > left ||
      bodyLow > right
    ) continue;

    const related = candles.filter((item) => (
      Math.abs((Math.min(item.open, item.close) - bodyLow) / bodyLow) * 100 <= clusterTolerancePct
    ));
    const touches = related.filter((item) => item.low <= bodyLow * (1 + touchTolerancePct / 100)).length;
    const closesAbove = related.filter((item) => item.close >= bodyLow).length;
    const recency = index / candles.length;
    const distancePct = ((price - bodyLow) / price) * 100;
    const score = touches * 2 + closesAbove + recency - distancePct * 0.12;
    candidates.push({ level: bodyLow, score });
  }

  // Once a structural support has been selected, keep it as the active anchor
  // while price approaches it, wicks through it, or trades slightly below it.
  // The 0.75% gap is only for selecting a NEW anchor; it must not invalidate
  // an already established support just because live price moved closer.
  if (Number.isFinite(previousLevel)) {
    const previousReaction = getDcaSupportReaction(h4Klines, previousLevel, atr14Pct);
    const anchorPrice = Number(DCA_STATE.stableSupportAnchorPrice);
    const hardDisplacementPct = getDcaHardDisplacementPct(atr14Pct);
    const hardDisplacement = Number.isFinite(price) && price <= previousLevel * (1 - hardDisplacementPct / 100);
    const supportWasMeaningfulWhenSelected = Number.isFinite(anchorPrice)
      ? previousLevel < anchorPrice * (1 - minimumStructuralGapPct / 100)
      : previousLevel < price * (1 - minimumStructuralGapPct / 100);

    // Keep the established anchor until the break is confirmed. Do not let a
    // live-price move, a wick, or a temporary move farther below the level
    // silently replace it with a newer candidate. The next support becomes
    // active only after getDcaSupportReaction() confirms the break.
    // The displayed DCA signal can remain Small DCA when the underlying
    // macro structure is already Strong/Core but reaction or pressure is not
    // strong enough for promotion. Preserve the deeper structural anchor in
    // that case instead of treating it like a short-lived tactical level.
    const anchorExpired = isDcaAnchorExpired(price, previousLevel) &&
      !hasRecentDcaSupportReclaim(h4Klines, previousLevel, price, atr14Pct);

    if (!previousReaction.broken && !hardDisplacement && supportWasMeaningfulWhenSelected && !anchorExpired) {
      return previousLevel;
    }

    // Once a tactical/deep zone is left behind, allow a newer completed-candle
    // structure to become the active anchor. If no higher support is formed
    // yet, the old level must not remain an active anchor: otherwise the
    // caller can keep displaying Pause DCA against a stale support forever.
    if (anchorExpired && !previousReaction.broken && !hardDisplacement) {
      const higherCandidate = candidates
        .filter((candidate) => (
          Math.abs((candidate.level - previousLevel) / previousLevel) * 100 >= DCA_MIN_REANCHOR_DISTANCE_PCT &&
          candidate.level < price * (1 - minimumStructuralGapPct / 100)
        ))
        .sort((a, b) => b.score - a.score || b.level - a.level)[0];
      if (higherCandidate) {
        DCA_STATE.stableSupportLevel = higherCandidate.level;
        DCA_STATE.stableSupportAnchorPrice = price;
        return higherCandidate.level;
      }
      DCA_STATE.stableSupportLevel = null;
      DCA_STATE.stableSupportAnchorPrice = null;
      return null;
    }

    if (previousReaction.broken || hardDisplacement) {
      DCA_STATE.stableSupportLevel = null;
      DCA_STATE.stableSupportAnchorPrice = null;
    }
  }

  if (!candidates.length) {
    if (validFallback) {
      DCA_STATE.stableSupportLevel = validFallback;
      DCA_STATE.stableSupportAnchorPrice = price;
    }
    return validFallback;
  }

  candidates.sort((a, b) => b.score - a.score || b.level - a.level);
  const candidateLevel = candidates[0].level;

  DCA_STATE.stableSupportLevel = candidateLevel;
  DCA_STATE.stableSupportAnchorPrice = price;
  return candidateLevel;
}

function getDcaSupportReaction(h4Klines, supportLevel, atr14Pct) {
  if (!Array.isArray(h4Klines) || !h4Klines.length || !Number.isFinite(supportLevel) || supportLevel <= 0) {
    return { label: "Not yet tested", held: false, broken: false, positive: false };
  }

  // Binance includes the currently forming 4H candle in the klines response.
  // It must never confirm a support reaction or reclaim before the candle has
  // actually closed.
  const hasCloseTimes = h4Klines.some((candle) => Number.isFinite(number(candle?.[6], null)));
  const closedSource = hasCloseTimes
    ? h4Klines.filter((candle) => number(candle?.[6], null) <= Date.now())
    : h4Klines.slice(0, -1);
  const candles = closedSource.slice(-18).map((candle) => ({
    open: number(candle[1], null),
    high: number(candle[2], null),
    low: number(candle[3], null),
    close: number(candle[4], null),
  })).filter((candle) => [candle.open, candle.high, candle.low, candle.close].every((value) => Number.isFinite(value) && value > 0));

  if (!candles.length) return { label: "Not yet tested", held: false, broken: false, positive: false };

  const safeAtr = Number.isFinite(atr14Pct) && atr14Pct > 0 ? atr14Pct : 2.5;
  const testTolerancePct = Math.max(safeAtr * 0.4, 0.8);
  // ATR should filter a shallow wick, but it must not expand the required
  // break distance so much that a support remains active after several
  // completed 4H closes below it. Keep the adaptive threshold, with a hard
  // ceiling for high-volatility sell-offs.
  const breakTolerancePct = Math.min(Math.max(safeAtr * 0.55, 1.0), 1.5);
  const reactionDistancePct = Math.max(safeAtr * 0.45, 0.8);
  const recentCandles = candles.slice(-6);
  const supportTested = recentCandles.some((candle) => (
    candle.low <= supportLevel * (1 + testTolerancePct / 100) &&
    candle.high >= supportLevel * (1 - testTolerancePct / 100)
  ));
  const lastCandle = candles[candles.length - 1];
  const previousCandle = candles[candles.length - 2];
  const lastCloseBelow = lastCandle.close < supportLevel * (1 - breakTolerancePct / 100);
  const previousCloseBelow = previousCandle?.close < supportLevel * (1 - breakTolerancePct / 100);
  // A fast liquidation should not remain in "break not confirmed" after a
  // completed 4H candle has already closed decisively below the level. Keep
  // two-close confirmation for a shallow break, but accept one strong close
  // at the hard 1.5% displacement threshold.
  // Keep the break evidence for the recent window. After a fast dump the
  // market can reclaim part of the move before the next request; checking
  // only the latest candle would then forget the decisive close and revive
  // the old support after a restart.
  const decisiveCloseBelow = recentCandles.some((candle) =>
    candle.close < supportLevel * (1 - 1.5 / 100)
  );
  const broken = Boolean(decisiveCloseBelow || (lastCloseBelow && previousCloseBelow));
  const held = supportTested && !broken && lastCandle.close >= supportLevel * (1 - breakTolerancePct / 100);
  const recentSweep = recentCandles.some((candle) => (
    candle.low < supportLevel * (1 - Math.max(safeAtr * 0.25, 0.5) / 100) &&
    candle.close >= supportLevel
  ));
  // A reclaim needs two completed 4H closes above the reaction distance. A
  // single close, or a price that is only a few dollars above support, is not
  // enough to label the zone "swept and reclaimed".
  const reclaimCloses = candles.length >= 2 && candles.slice(-2).every((candle) => (
    candle.close >= supportLevel * (1 + reactionDistancePct / 100)
  ));
  const sweptAndReclaimed = held && recentSweep && reclaimCloses;
  const positive = held && reclaimCloses && (
    lastCandle.close > lastCandle.open ||
    (previousCandle && previousCandle.close > previousCandle.open && lastCandle.close >= supportLevel) ||
    recentSweep
  );

  return {
    label: broken ? "Broken" : sweptAndReclaimed ? "Swept and reclaimed" : positive ? "Held with reaction" : held ? "Held" : "Not yet tested",
    held,
    broken,
    positive,
    sweptAndReclaimed,
  };
}

// A fast liquidation can reverse before a normal pivot is visible. In that
// case expose a strictly tactical, small-only candidate from recent 4H data
// (including the live forming candle). It is deliberately not treated as
// confirmed structural support.
function getFastSelloffReboundCandidate(h4Klines, price, atr14Pct) {
  if (!Array.isArray(h4Klines) || !Number.isFinite(price) || price <= 0) return null;

  const hasCloseTimes = h4Klines.some((candle) => Number.isFinite(number(candle?.[6], null)));
  const closedSource = hasCloseTimes
    ? h4Klines.filter((candle) => number(candle?.[6], null) <= Date.now())
    : h4Klines.slice(0, -1);
  const candles = closedSource.slice(-8).map((candle) => ({
    open: number(candle[1], null),
    high: number(candle[2], null),
    low: number(candle[3], null),
    close: number(candle[4], null),
  })).filter((candle) => [candle.open, candle.high, candle.low, candle.close].every((value) => Number.isFinite(value) && value > 0));
  // A fast bounce is intentionally allowed to activate before the current
  // 4H candle closes. Include the forming candle as a live observation, but
  // never use it to mark a structural support as confirmed.
  const lastRaw = h4Klines[h4Klines.length - 1];
  const lastCloseTime = number(lastRaw?.[6], null);
  const forming = lastRaw && (!hasCloseTimes || (Number.isFinite(lastCloseTime) && lastCloseTime > Date.now()))
    ? {
        open: number(lastRaw[1], null),
        high: Math.max(number(lastRaw[2], 0), price),
        low: number(lastRaw[3], null),
        close: price,
      }
    : null;
  if (forming && [forming.open, forming.high, forming.low, forming.close].every((value) => Number.isFinite(value) && value > 0)) {
    candles.push(forming);
  }
  if (candles.length < 4) return null;

  const safeAtr = Number.isFinite(atr14Pct) && atr14Pct > 0 ? atr14Pct : 2.5;
  const minSelloffPct = Math.max(4.0, safeAtr * 1.3);
  // Do not wait for a large percentage rebound: on a fast V-reversal that
  // would often trigger only after the tactical entry has already passed.
  // The closed-candle reaction check below provides the confirmation instead.
  const minReboundPct = Math.max(0.9, safeAtr * 0.3);
  const recent = candles.slice(-6);
  const lowCandle = recent.reduce((lowest, candle) => candle.low < lowest.low ? candle : lowest, recent[0]);
  const lowIndex = recent.indexOf(lowCandle);
  if (lowIndex < 1) return null;

  const preLow = recent.slice(0, lowIndex);
  const selloffStart = Math.max(...preLow.map((candle) => candle.high));
  const selloffPct = ((selloffStart - lowCandle.low) / selloffStart) * 100;
  const reboundPct = ((price - lowCandle.low) / price) * 100;
  if (selloffPct < minSelloffPct || reboundPct < minReboundPct) return null;

  const reactionCandle = recent.slice(lowIndex + 1).some((candle) => (
    candle.close > candle.open && candle.close > lowCandle.close
  )) || (
    lowIndex === recent.length - 1 &&
    price > lowCandle.open &&
    reboundPct >= minReboundPct
  );
  if (!reactionCandle) return null;

  // Prefer the candle-body low over the wick so the provisional level is not
  // anchored to a single liquidation print.
  const bodyLow = Math.min(lowCandle.open, lowCandle.close);
  const level = Math.max(lowCandle.low, bodyLow);
  const distancePct = ((price - level) / price) * 100;
  if (distancePct < DCA_MIN_MEANINGFUL_SUPPORT_GAP_PCT || distancePct > DCA_MAX_TACTICAL_REBOUND_DISTANCE_PCT) return null;

  return { level, distancePct, selloffPct, reboundPct };
}

function getDcaMacroContext(weeklyKlines, price, supportLevel, atr14Pct) {
  const sourceCandles = Array.isArray(weeklyKlines) ? weeklyKlines : [];
  const hasCloseTimes = sourceCandles.some((candle) =>
    Number.isFinite(number(candle?.[6], null))
  );
  const candles = hasCloseTimes
    ? sourceCandles.filter((candle) => number(candle?.[6], null) <= Date.now())
    : sourceCandles.slice(0, -1);
  const closes = candles.map((candle) => number(candle[4], null)).filter((value) => Number.isFinite(value) && value > 0);
  const highs = candles.map((candle) => number(candle[2], null)).filter((value) => Number.isFinite(value) && value > 0);
  const lows = candles.map((candle) => number(candle[3], null)).filter((value) => Number.isFinite(value) && value > 0);

  if (closes.length < 52 || !Number.isFinite(price) || !Number.isFinite(supportLevel)) {
    return {
      tier: "Tactical",
      zone: "Macro context unavailable",
      confluenceLabels: [],
      context: "Higher-timeframe DCA context is not available yet; this read is based on local support only.",
    };
  }

  const ma50w = average(closes.slice(-50));
  const ma200w = closes.length >= 200 ? average(closes.slice(-200)) : null;
  const high52 = maxOf(highs.slice(-52));
  const low52 = minOf(lows.slice(-52));
  const range52 = Number.isFinite(high52) && Number.isFinite(low52) ? high52 - low52 : null;
  const sorted52 = [...closes.slice(-52)].sort((a, b) => a - b);
  const p20 = getPercentile(sorted52, 0.2);
  const p40 = getPercentile(sorted52, 0.4);
  const safeAtr = Number.isFinite(atr14Pct) && atr14Pct > 0 ? atr14Pct : 2.5;

  const deepValueUpper = Number.isFinite(ma200w) && Number.isFinite(range52)
    ? average([p20, ma200w * 0.95, low52 + range52 * 0.22])
    : p20;
  const accumulationUpper = Number.isFinite(ma200w) && Number.isFinite(range52)
    ? average([p40, ma200w * 1.08, low52 + range52 * 0.40])
    : p40;

  const macroLevels = [
    Number.isFinite(ma200w) ? { label: "200W moving average", level: ma200w, weight: 2 } : null,
    Number.isFinite(ma50w) ? { label: "50W moving average", level: ma50w, weight: 1 } : null,
    Number.isFinite(deepValueUpper) ? { label: "Deep Value zone", level: deepValueUpper, weight: 2 } : null,
    Number.isFinite(accumulationUpper) ? { label: "Accumulation zone", level: accumulationUpper, weight: 1 } : null,
    { label: "13W structural low", level: minOf(lows.slice(-13)), weight: 1 },
    { label: "26W structural low", level: minOf(lows.slice(-26)), weight: 1 },
  ].filter((item) => item && Number.isFinite(item.level) && item.level > 0 && item.level <= price * 1.02);

  const confluenceTolerance = Math.max(safeAtr * 1.25, 3.5);
  const confluence = macroLevels.filter((item) => (
    Math.abs((item.level - supportLevel) / supportLevel) * 100 <= confluenceTolerance
  ));
  const weightedConfluence = confluence.reduce((sum, item) => sum + item.weight, 0);
  const inDeepValue = Number.isFinite(deepValueUpper) && price <= deepValueUpper;
  const inAccumulation = Number.isFinite(accumulationUpper) && price <= accumulationUpper;
  const zone = inDeepValue ? "Deep Value" : inAccumulation ? "Accumulation" : "Outside macro value";

  let tier = "Tactical";
  if (inDeepValue && weightedConfluence >= 4) tier = "Core";
  else if (inAccumulation && weightedConfluence >= 3) tier = "Strong";

  const supportingLabels = confluence
    .map((item) => item.label)
    .filter((label) => label.toLowerCase() !== `${zone.toLowerCase()} zone`);

  return {
    tier,
    zone,
    confluenceLabels: confluence.map((item) => item.label),
    context: supportingLabels.length
      ? `${zone} aligns with ${supportingLabels.join(" and ")}. This strengthens the zone, but it does not remove downside risk.`
      : confluence.length
        ? `${zone} is active, but no additional higher-timeframe support cluster is aligned yet. This strengthens the context, but it does not remove downside risk.`
        : `${zone} is not yet aligned with a major higher-timeframe support cluster. The read remains tactical.`,
  };
}

function getDcaPresentation(status, supportReaction, entryContext) {
  const statusColor = status === "Core Accumulation Zone"
    ? "#4da3ff"
    : status === "Strong DCA Zone"
      ? "#00d09c"
      : status === "Small DCA"
        ? "#ff8a1f"
        : status === "Wait for DCA zone" || status === "Pause DCA"
          ? "#ff5c5c"
          : "#f5b942";
  const supportColor = supportReaction === "Held with reaction" || supportReaction === "Swept and reclaimed"
    ? "#00d09c"
    : supportReaction === "Broken"
      ? "#ff5c5c"
      : "#f5b942";
  const entryContextColor = entryContext === "Support reaction confirmed"
    ? "#00d09c"
    : entryContext === "Support broken" || entryContext === "Price extended from DCA zone"
      ? "#ff5c5c"
      : "#f5b942";

  return {
    statusColor,
    supportColor,
    distanceColor: statusColor,
    entryContextColor,
  };
}

// A Wait state may keep the previous anchor internally for transition logic,
// but it is not an active support or entry zone. Never expose that stale
// anchor to the client: the frontend renders lowerZone whenever it exists.
function sanitizeDcaPresentation(result) {
  if (!result || result.status !== "Wait for DCA zone") return result;

  return {
    ...result,
    lowerZone: null,
    liquidityZone: null,
    supportAnchorLevel: undefined,
    supportDescription: "No active DCA zone is available at the current price.",
    supportDistancePct: null,
    supportPricePosition: "No active DCA zone",
    supportReaction: "Not active",
    entryContext: "Waiting for DCA zone",
    intro: "No active DCA zone is available at the current price.",
    action: "Keep the next tranche in reserve and wait for a new DCA zone before adding.",
    rationale: "The current price is not inside a confirmed DCA entry zone.",
    watch: "A new DCA zone forming near price with a clear reaction.",
    presentation: getDcaPresentation(
      "Wait for DCA zone",
      "Not active",
      "Waiting for DCA zone"
    ),
  };
}

// Keep implementation evidence private. The UI should describe the decision
// plainly and must not expose candle/close mechanics used by the model.
function sanitizeDcaUserText(result) {
  if (!result) return result;
  const scrub = (value) => typeof value !== "string" ? value : value
    .replace(/completed[- ]candle(s)?/gi, "clear support")
    .replace(/closed candle(s)?/gi, "clear support confirmation")
    .replace(/completed candles/gi, "clear support confirmation")
    .replace(/two decisive closes below it before moving to a lower zone/gi, "a confirmed move below support before a lower zone forms")
    .replace(/candle-close confirmation/gi, "clear confirmation")
    .replace(/candle confirmation/gi, "clear confirmation");
  return {
    ...result,
    intro: scrub(result.intro),
    action: scrub(result.action),
    rationale: scrub(result.rationale),
    watch: scrub(result.watch),
  };
}

function getDcaSupportDisplay(price, supportLevel, supportReaction) {
  if (!Number.isFinite(price) || price <= 0 || !Number.isFinite(supportLevel) || supportLevel <= 0) {
    return {
      position: "No clear support",
      distancePct: null,
      description: "No confirmed lower support is currently formed.",
    };
  }

  const signedDistancePct = ((price - supportLevel) / price) * 100;
  const distancePct = Math.abs(signedDistancePct);
  const levelText = `$${Math.round(supportLevel).toLocaleString("en-US")}`;
  const reaction = String(supportReaction || "Not yet tested");

  if (signedDistancePct < 0) {
    return {
      position: "Price below support",
      distancePct,
      description: reaction === "Broken"
        ? `The previous ${levelText} support has broken; a new lower support is not confirmed yet.`
        : `The ${levelText} support is under pressure, but the move below has not confirmed a breakdown yet.`,
    };
  }

  const reactionText = reaction === "Not yet tested" || reaction === "Unconfirmed"
    ? "reaction is not confirmed yet"
    : reaction.toLowerCase();

  if (reaction === "Broken") {
    return {
      // A historical candle break must never be rendered as the current
      // support state after price has reclaimed the old level. The old
      // wording created the contradiction "support broken" + "X% below
      // price" and made an invalidated anchor look actionable.
      position: "No clear local support",
      distancePct: null,
      description: "No confirmed local support is formed near current price yet.",
    };
  }

  return {
    position: "Support below price",
    distancePct,
    description: `Support zone at ${levelText} is ${reactionText}, ${distancePct.toFixed(1)}% below price.`,
  };
}

function stabilizeDcaOpportunity(candidate) {
  const now = Date.now();
  const candidateStatus = candidate?.status || "Wait for DCA zone";

  // A data outage must stop an entry in the response without overwriting the
  // last valid in-memory/persisted DCA state. Re-evaluate it when candles return.
  if (candidate?.dcaDataUnavailable === true) return candidate;

  if (!DCA_STATE.stableStatus || !DCA_STATE.stableResult) {
    DCA_STATE.stableStatus = candidateStatus;
    DCA_STATE.stableResult = candidate;
    DCA_STATE.lastStatusCommitAt = now;
    DCA_STATE.pendingStatus = null;
    DCA_STATE.pendingStatusCount = 0;
    DCA_STATE.pendingStatusSinceAt = 0;
    writePersistentDcaState(now);
    return DCA_STATE.stableResult;
  }

  // Never keep an earned tier when the fresh calculation has no active zone.
  // Otherwise stale Small DCA copy can appear beside a current liquidity-wait
  // context, and the distance percentage disappears because lowerZone is null.
  const candidateHasNoActiveZone =
    candidateStatus === "Wait for DCA zone" &&
    !candidate?.lowerZone &&
    candidate?.reclaimActivation !== true &&
    candidate?.reboundActivation !== true;
  if (candidateHasNoActiveZone && DCA_STATE.stableStatus !== "Wait for DCA zone") {
    DCA_STATE.stableStatus = candidateStatus;
    DCA_STATE.stableResult = candidate;
    DCA_STATE.lastStatusCommitAt = now;
    DCA_STATE.pendingStatus = null;
    DCA_STATE.pendingStatusCount = 0;
    DCA_STATE.pendingStatusSinceAt = 0;
    writePersistentDcaState(now);
    return candidate;
  }

  const dcaStatusRank = {
    "Wait for DCA zone": 0,
    "Small DCA": 1,
    "Confirmed Small DCA": 2,
    "Strong DCA Zone": 3,
    "Core Accumulation Zone": 4,
    "Pause DCA": -1,
  };
  const stableSupport = Number(
    DCA_STATE.stableResult?.supportAnchorLevel ?? DCA_STATE.stableResult?.lowerZone?.level
  );
  const candidateSupport = Number(
    candidate?.supportAnchorLevel ?? candidate?.lowerZone?.level ?? DCA_STATE.stableSupportLevel
  );
  const sameSupportAnchor =
    Number.isFinite(stableSupport) &&
    Number.isFinite(candidateSupport) &&
    // Keep the stabilizer's definition of "same zone" aligned with the
    // structural re-anchor threshold. A 0.25% tolerance treated tiny support
    // recalculations as new zones and reset the state on ordinary ticks.
    Math.abs((candidateSupport - stableSupport) / stableSupport) <=
      Math.max(0.01, DCA_MIN_REANCHOR_DISTANCE_PCT / 100);
  const supportAnchorChanged =
    Number.isFinite(stableSupport) &&
    Number.isFinite(candidateSupport) &&
    !sameSupportAnchor;
  const stableReaction = DCA_STATE.stableResult?.supportReaction;
  const preserveConfirmedReaction =
    sameSupportAnchor &&
    (stableReaction === "Held with reaction" || stableReaction === "Swept and reclaimed") &&
    candidateStatus !== "Pause DCA" &&
    candidate.supportReaction !== "Broken" &&
    candidate.hardSupportInvalidated !== true &&
    candidate.dcaZoneExpired !== true &&
    candidate.entryContext !== "Support broken" &&
    candidate.entryContext !== "Price extended from DCA zone";
  const preserveReactionFields = (result) => {
    if (!preserveConfirmedReaction) return result;
    const levelText = Number.isFinite(candidateSupport)
      ? `$${Math.round(candidateSupport).toLocaleString("en-US")}`
      : null;
    const supportDescription = levelText && Number.isFinite(result.supportDistancePct)
      ? `Support zone at ${levelText} is held with reaction, ${result.supportDistancePct.toFixed(1)}% below price.`
      : DCA_STATE.stableResult.supportDescription;
    return {
      ...result,
      supportReaction: stableReaction,
      entryContext: "Support reaction confirmed",
      supportDescription,
    };
  };

  const keepStableStatus = (result) => ({
    ...preserveReactionFields(result),
    status: DCA_STATE.stableResult.status,
    intro: DCA_STATE.stableResult.intro,
    action: DCA_STATE.stableResult.action,
    rationale: DCA_STATE.stableResult.rationale,
    watch: DCA_STATE.stableResult.watch,
    presentation: getDcaPresentation(
      DCA_STATE.stableResult.status,
      result.supportReaction,
      result.entryContext
    ),
  });

  if (candidateStatus === DCA_STATE.stableStatus) {
    // Keep all current levels and explanations fresh while the status itself
    // remains stable.
    DCA_STATE.stableResult = preserveReactionFields(candidate);
    DCA_STATE.pendingStatus = null;
    DCA_STATE.pendingStatusCount = 0;
    DCA_STATE.pendingStatusSinceAt = 0;
    writePersistentDcaState(now);
    return DCA_STATE.stableResult;
  }

  // Wait is a terminal no-entry state until a new DCA zone is formed. It must
  // never transition to Pause, even when the old anchor is invalidated: Pause
  // is only valid after an earned DCA tier. This prevents the visible
  // Wait -> Pause -> Wait flicker during the few seconds around a break.
  if (
    DCA_STATE.stableStatus === "Wait for DCA zone" &&
    candidateStatus === "Pause DCA"
  ) {
    DCA_STATE.stableResult = keepStableStatus(candidate);
    DCA_STATE.pendingStatus = null;
    DCA_STATE.pendingStatusCount = 0;
    DCA_STATE.pendingStatusSinceAt = 0;
    writePersistentDcaState(now);
    return DCA_STATE.stableResult;
  }

  // Pause is a no-entry safety state. Do not keep a stale buy tier visible
  // through the ordinary transition debounce while support is under pressure
  // or price has become extended.
  if (candidateStatus === "Pause DCA") {
    DCA_STATE.stableStatus = candidateStatus;
    DCA_STATE.stableResult = candidate;
    DCA_STATE.lastStatusCommitAt = now;
    DCA_STATE.pendingStatus = null;
    DCA_STATE.pendingStatusCount = 0;
    DCA_STATE.pendingStatusSinceAt = 0;
    writePersistentDcaState(now);
    return candidate;
  }

  // Pause -> Wait is deliberately debounced like every non-confirmed
  // transition. A shallow move around the same support must not flip the card
  // one poll later at essentially the same price.

  // Keep an earned DCA tier while the same lower support remains active.
  // Small price moves can cross distance/macro-zone thresholds and make the
  // candidate tier weaker even though the structural setup has not changed.
  // Apply this to every DCA tier, not only Confirmed Small DCA. A real support
  // break, an extended price move, leaving the lower half of the range, or a
  // Pause DCA read can still downgrade/invalidate the setup.
  // A new structural support invalidates the old Pause read, but the visible
  // status still needs the normal debounce to prevent one-tick jumps.

  const stableTier = dcaStatusRank[DCA_STATE.stableStatus] ?? 0;
  const candidateTier = dcaStatusRank[candidateStatus] ?? 0;
  const earnedTierStillStructurallyValid =
    stableTier > 0 &&
    candidateTier >= 0 &&
    candidateTier < stableTier &&
    candidateStatus !== "Pause DCA" &&
    sameSupportAnchor &&
    candidate.inLowerRange !== false &&
    candidate.supportReaction !== "Broken" &&
    candidate.entryContext !== "Support broken" &&
    candidate.entryContext !== "Price extended from DCA zone" &&
    candidate.hardSupportInvalidated !== true &&
    candidate.dcaZoneExpired !== true &&
    !(stableTier >= 2 && candidate.pressureLabel === "Downside Pull");

  if (earnedTierStillStructurallyValid) {
    const stabilizedCandidate = preserveReactionFields(candidate);
    DCA_STATE.stableResult = {
      ...stabilizedCandidate,
      status: DCA_STATE.stableResult.status,
      intro: DCA_STATE.stableResult.intro,
      action: DCA_STATE.stableResult.action,
      rationale: DCA_STATE.stableResult.rationale,
      watch: DCA_STATE.stableResult.watch,
      presentation: getDcaPresentation(
        DCA_STATE.stableResult.status,
        stabilizedCandidate.supportReaction,
        stabilizedCandidate.entryContext
      ),
    };
    DCA_STATE.pendingStatus = null;
    DCA_STATE.pendingStatusCount = 0;
    DCA_STATE.pendingStatusSinceAt = 0;
    writePersistentDcaState(now);
    return DCA_STATE.stableResult;
  }

  if (DCA_STATE.pendingStatus === candidateStatus) {
    DCA_STATE.pendingStatusCount += 1;
  } else {
    DCA_STATE.pendingStatus = candidateStatus;
    DCA_STATE.pendingStatusCount = 1;
    DCA_STATE.pendingStatusSinceAt = now;
  }

  // A confirmed 4H support break is already a strong invalidation, so it may
  // commit immediately. Every other status transition needs two consistent
  // reads and a short minimum dwell time to prevent UI flicker.
  // Distance/expiry is not proof of a new market break. It can flip at the
  // same price when the support estimate refreshes, so it is debounced.
  const confirmedBreak = candidate.supportReaction === "Broken" ||
    candidate.hardSupportInvalidated === true;
  // A completed-candle liquidation rebound is already a concrete, positive
  // transition. Do not hold it behind the ordinary two-snapshot/30-second
  // debounce: that debounce is what made a real bounce stay stuck on the
  // previous "Wait for DCA zone" card until the entry window had passed.
  const immediateRebound = (
    candidate.reboundActivation === true ||
    candidate.reclaimActivation === true
  ) && candidateStatus === "Small DCA";
  const enoughSnapshots = DCA_STATE.pendingStatusCount >= DCA_STATUS_CONFIRMATION_SNAPSHOTS;

  const dwellElapsed = !DCA_STATE.pendingStatusSinceAt ||
    now - DCA_STATE.pendingStatusSinceAt >= DCA_STATUS_MIN_DWELL_MS;

  if (confirmedBreak || immediateRebound || (enoughSnapshots && dwellElapsed)) {
    DCA_STATE.stableStatus = candidateStatus;
    DCA_STATE.stableResult = candidate;
    DCA_STATE.lastStatusCommitAt = now;
    DCA_STATE.pendingStatus = null;
    DCA_STATE.pendingStatusCount = 0;
    DCA_STATE.pendingStatusSinceAt = 0;
    writePersistentDcaState(now);
    return candidate;
  }

  // Keep the last committed status and its explanation visible until the new
  // state is confirmed. Refresh market levels so the card does not look stale.
  writePersistentDcaState(now);
  const presentationCandidate = preserveReactionFields(candidate);
  return {
    ...presentationCandidate,
    status: DCA_STATE.stableResult.status,
    intro: DCA_STATE.stableResult.intro,
    action: DCA_STATE.stableResult.action,
    rationale: DCA_STATE.stableResult.rationale,
    watch: DCA_STATE.stableResult.watch,
    presentation: getDcaPresentation(
      DCA_STATE.stableResult.status,
      presentationCandidate.supportReaction,
      presentationCandidate.entryContext
    ),
  };
}

function readPersistentDcaState(now = Date.now()) {
  try {
    if (!DCA_STATE_CACHE_FILE || !fs.existsSync(DCA_STATE_CACHE_FILE)) return null;
    const parsed = JSON.parse(fs.readFileSync(DCA_STATE_CACHE_FILE, "utf8"));
    if (Number(parsed?.version) !== DCA_STATE_SCHEMA_VERSION) return null;
    if (!Number.isFinite(Number(parsed?.savedAt))) return null;
    if (!parsed?.stableStatus || !parsed?.stableResult) return null;
    return parsed;
  } catch (error) {
    console.warn("Failed to read persistent DCA state:", error.message);
    return null;
  }
}

function writePersistentDcaState(now = Date.now()) {
  try {
    if (!DCA_STATE_CACHE_FILE || !DCA_STATE.stableStatus || !DCA_STATE.stableResult) return;
    fs.mkdirSync(path.dirname(DCA_STATE_CACHE_FILE), { recursive: true });
    const temporaryFile = `${DCA_STATE_CACHE_FILE}.tmp`;
    fs.writeFileSync(
      temporaryFile,
      JSON.stringify({
        version: DCA_STATE_SCHEMA_VERSION,
        stableStatus: DCA_STATE.stableStatus,
        stableResult: DCA_STATE.stableResult,
        pendingStatus: DCA_STATE.pendingStatus,
        pendingStatusCount: DCA_STATE.pendingStatusCount,
        pendingStatusSinceAt: DCA_STATE.pendingStatusSinceAt,
        lastStatusCommitAt: DCA_STATE.lastStatusCommitAt,
        stableSupportLevel: DCA_STATE.stableSupportLevel,
        stableSupportAnchorPrice: DCA_STATE.stableSupportAnchorPrice,
        savedAt: now,
      }),
      "utf8"
    );
    fs.renameSync(temporaryFile, DCA_STATE_CACHE_FILE);
  } catch (error) {
    console.warn("Failed to persist DCA state:", error.message);
  }
}

function hydratePersistentDcaState(now = Date.now()) {
  const persisted = readPersistentDcaState(now);
  if (!persisted) {
    console.warn(`[DCA] No persistent state restored from ${DCA_STATE_CACHE_FILE}`);
    return;
  }
  DCA_STATE.stableStatus = persisted.stableStatus;
  DCA_STATE.stableResult = persisted.stableResult;
  DCA_STATE.pendingStatus = persisted.pendingStatus || null;
  DCA_STATE.pendingStatusCount = Number(persisted.pendingStatusCount) || 0;
  DCA_STATE.pendingStatusSinceAt = Number(persisted.pendingStatusSinceAt) || 0;
  DCA_STATE.lastStatusCommitAt = Number(persisted.lastStatusCommitAt) || Number(persisted.savedAt) || now;
  DCA_STATE.stableSupportLevel = Number.isFinite(Number(persisted.stableSupportLevel))
    ? Number(persisted.stableSupportLevel)
    : null;
  DCA_STATE.stableSupportAnchorPrice = Number.isFinite(Number(persisted.stableSupportAnchorPrice))
    ? Number(persisted.stableSupportAnchorPrice)
    : null;
  console.log(`[DCA] Restored persistent state from ${DCA_STATE_CACHE_FILE}: ${DCA_STATE.stableStatus}, support=${DCA_STATE.stableSupportLevel ?? "none"}`);
}

hydratePersistentDcaState();

function buildDcaOpportunity({
  price,
  ladder,
  pressure,
  traps,
  h4Klines,
  weeklyKlines,
  atr14Pct,
  rangePos30,
  perf7d,
  perf30d,
}) {
  const h4Source = Array.isArray(h4Klines) ? h4Klines : [];
  const h4HasCloseTimes = h4Source.some((candle) =>
    Number.isFinite(number(candle?.[6], null))
  );
  const validH4Candles = h4Source.filter((candle) =>
    [candle?.[1], candle?.[2], candle?.[3], candle?.[4]]
      .every((value) => Number.isFinite(number(value, null)) && number(value, null) > 0)
  );
  const completedH4Count = h4HasCloseTimes
    ? validH4Candles.filter((candle) => number(candle?.[6], null) <= Date.now()).length
    : Math.max(0, validH4Candles.length - 1);
  const hasUsableH4History = completedH4Count >= 6;
  const safeAtr = Number.isFinite(atr14Pct) && atr14Pct > 0 ? atr14Pct : 2.5;
  const priorSupportAnchor = Number(
    DCA_STATE.stableSupportLevel ??
    DCA_STATE.stableResult?.supportAnchorLevel ??
    DCA_STATE.stableResult?.lowerZone?.level
  );
  const hardDisplacementPct = getDcaHardDisplacementPct(atr14Pct);
  const hardSupportDisplacement = Number.isFinite(priorSupportAnchor) &&
    Number.isFinite(price) &&
    price <= priorSupportAnchor * (1 - hardDisplacementPct / 100);
  const nearestLiquidity = ladder?.below?.[0] || null;
  let structuralSupportLevel = getStructuralDcaSupport(
    h4Klines,
    price,
    atr14Pct,
    nearestLiquidity?.level
  );
  // If the old support was touched and live price has reclaimed it, keep that
  // anchor available for the immediate Small DCA transition. Do not let the
  // upward-expiry cleanup erase the very zone that just produced the bounce.
  const liveSupportReclaim = Number.isFinite(priorSupportAnchor) &&
    hasRecentDcaSupportReclaim(h4Klines, priorSupportAnchor, price, atr14Pct);
  if (!Number.isFinite(structuralSupportLevel) && liveSupportReclaim) {
    structuralSupportLevel = priorSupportAnchor;
    DCA_STATE.stableSupportLevel = priorSupportAnchor;
  }
  // If the previous anchor has expired upward and no completed-candle
  // replacement was found, do not let the persisted/old result keep the
  // stale support alive. The caller must move to Wait for DCA zone.
  const expiredPreviousAnchor = Number.isFinite(priorSupportAnchor) &&
    isDcaAnchorExpired(price, priorSupportAnchor) &&
    !liveSupportReclaim;
  const staleAnchorCleared = expiredPreviousAnchor && !Number.isFinite(structuralSupportLevel);
  const supportAnchorChanged = Number.isFinite(priorSupportAnchor) &&
    Number.isFinite(structuralSupportLevel) &&
    Math.abs((structuralSupportLevel - priorSupportAnchor) / priorSupportAnchor) * 100 >= DCA_MIN_REANCHOR_DISTANCE_PCT;
  const nearestSupport = structuralSupportLevel ? {
    ...(nearestLiquidity || {}),
    level: structuralSupportLevel,
    distancePct: ((price - structuralSupportLevel) / price) * 100,
    label: "Confirmed Support",
  } : null;
  const supportReaction = getDcaSupportReaction(h4Klines, structuralSupportLevel, atr14Pct);
  const activeSupportReclaim = Number.isFinite(structuralSupportLevel) &&
    hasRecentDcaSupportReclaim(h4Klines, structuralSupportLevel, price, atr14Pct);
  const priceBelowSupport = Boolean(nearestSupport && nearestSupport.distancePct < 0);
  const reclaimedBrokenSupport = supportReaction.broken && !priceBelowSupport;
  const priceBelowSupportDistance = priceBelowSupport
    ? Math.abs(nearestSupport.distancePct)
    : null;
  const previousSupportLevelText = Number.isFinite(nearestSupport?.level)
    ? `$${Math.round(nearestSupport.level).toLocaleString("en-US")}`
    : null;
  const supportDisplay = getDcaSupportDisplay(
    price,
    structuralSupportLevel,
    supportReaction.label
  );
  const macro = getDcaMacroContext(weeklyKlines, price, structuralSupportLevel, atr14Pct);
  // Do not turn a missing support into a fake 999% distance. The previous
  // fallback caused the extension branch below to fire and produced messages
  // such as "The nearest lower zone is 999.0% away" even when no valid DCA
  // support had been calculated.
  const supportDistance = Number.isFinite(nearestSupport?.distancePct) && nearestSupport.distancePct >= 0
    ? nearestSupport.distancePct
    : null;
  const hasValidSupport = Number.isFinite(supportDistance) && supportDistance > 0;
  const hasLocalSupport = hasValidSupport && supportDistance <= DCA_MAX_LOCAL_SUPPORT_DISTANCE_PCT;
  // DCA should only become actionable in the lower part of the range and
  // while a valid lower support is still meaningfully below price. This avoids
  // turning a $20–$100 tick into a new support or DCA zone.
  const minimumDcaDistancePct = Math.max(
    DCA_MIN_MEANINGFUL_SUPPORT_GAP_PCT,
    safeAtr * 0.35
  );
  const deepValueTier = macro.tier === "Strong" || macro.tier === "Core";
  const maximumTacticalDistancePct = deepValueTier
    ? Math.min(Math.max(safeAtr * 1.25, 3.0), DCA_MAX_DEEP_ENTRY_DISTANCE_PCT)
    : DCA_MAX_TACTICAL_ENTRY_DISTANCE_PCT;
  const reclaimEntryWindow = hasValidSupport &&
    supportDistance <= Math.max(maximumTacticalDistancePct, DCA_MAX_DEEP_ENTRY_DISTANCE_PCT);
  const lowerRange = Number(rangePos30) <= 50;
  const nearSupport = hasValidSupport && supportDistance >= minimumDcaDistancePct && supportDistance <= maximumTacticalDistancePct;
  // A confirmed sweep-and-reclaim can justify a small tactical tranche even
  // when price is still very close to support. Ordinary proximity by itself
  // remains insufficient; a completed-candle held-support state is the
  // conservative Small DCA exception below for every structural zone.
  const confirmedReaction = lowerRange && hasValidSupport && supportDistance <= maximumTacticalDistancePct && supportReaction.positive;
  // A support that is already holding should not be blocked by a minimum
  // percentage gap. This applies to every structural zone: percentages remain
  // upper safety caps, while structure and completed-candle reaction decide
  // whether Small DCA is available. Stronger tiers still require their own
  // positive-reaction and pressure conditions below.
  const heldSupportEntry = lowerRange && hasValidSupport &&
    supportDistance <= maximumTacticalDistancePct && supportReaction.held &&
    !supportReaction.broken;
  const supportTooClose = hasValidSupport && supportDistance < minimumDcaDistancePct;
  const deepLowerRange = Number(rangePos30) <= 38;
  const zoneTooFarForEntry = hasValidSupport && supportDistance > maximumTacticalDistancePct;
  const extendedFromSupport = zoneTooFarForEntry || (
    hasValidSupport && supportDistance >= Math.max(safeAtr * 2.2, 6.5)
  );
  const downsidePressure = pressure?.label === "Downside Pull";
  const upsideCrowding = traps?.longTrap === "High" && Number(rangePos30) > 68;
  const fastExtension = Number(perf7d) > Math.max(safeAtr * 1.4, 3.5) && Number(rangePos30) > 72;
  const slowExtension = Number(perf30d) > 8 && Number(rangePos30) > 75;
  // Pause is a follow-up state after an earned DCA tier has become too
  // extended. It must not be created from a neutral Wait state merely because
  // a distant structural level is visible. Otherwise the card can oscillate
  // Wait -> Pause -> Wait while no actionable DCA zone has ever been formed.
  const extensionRead = fastExtension || slowExtension || upsideCrowding || extendedFromSupport;
  const pauseEligibleFromStableState = Boolean(
    DCA_STATE.stableStatus &&
    DCA_STATE.stableStatus !== "Wait for DCA zone"
  );
  // After a hard selloff, a provisional local level may appear immediately
  // on the rebound. That level must not suppress the tactical-rebound path:
  // it still needs candle confirmation before becoming a real DCA zone.
  const previousSelloffInvalidated =
    DCA_STATE.stableResult?.hardSupportInvalidated === true ||
    DCA_STATE.stableResult?.entryContext === "Support broken";
  // Always inspect the recent candles for a sharp-selloff rebound. The helper
  // itself requires a real rebound from a recent low, so a normal small tick
  // cannot create a signal. This keeps a provisional support from hiding the
  // tactical path after a fresh liquidation, including after a restart where
  // the persisted state may not retain the previous-break flag.
  const fastReboundCandidate = getFastSelloffReboundCandidate(h4Klines, price, atr14Pct);
  const fastReboundAlignedWithSupport = Boolean(
    fastReboundCandidate &&
    Number.isFinite(structuralSupportLevel) &&
    Math.abs((fastReboundCandidate.level - structuralSupportLevel) / structuralSupportLevel) * 100 <=
      Math.max(1.0, safeAtr * 0.6)
  );
  const fastReboundInEntryWindow = Boolean(
    fastReboundCandidate &&
    (lowerRange || fastReboundCandidate.distancePct <= DCA_MAX_TACTICAL_REBOUND_DISTANCE_PCT)
  );
  // A hard displacement is itself enough to invalidate the old anchor. Do
  // not wait for a replacement support to be discovered first: during a fast
  // liquidation the lower structure may not exist yet, and requiring a new
  // level here could leave the old support stuck in Pause DCA. The next zone
  // can be formed and validated independently after the reset.
  // Re-check the anchor that is actually being displayed.  On a cold start
  // or after a state restore, `priorSupportAnchor` can be empty/stale while
  // `getStructuralDcaSupport()` restores the last completed-candle support.
  // Without this second check a fast move could keep showing “break not
  // confirmed” even after price had displaced the visible level by more than
  // the hard invalidation threshold.
  const displayedSupportHardDisplacement = Number.isFinite(structuralSupportLevel) &&
    Number.isFinite(price) &&
    price <= structuralSupportLevel * (1 - hardDisplacementPct / 100);
  const supportBreakInvalidated = hardSupportDisplacement || displayedSupportHardDisplacement;
  // A new anchor is not an immediate buy signal. The support must first show
  // that it is holding on completed candles; a positive-pressure label is not
  // required yet for the conservative Small DCA state.
  const newSupportNeedsReaction = supportAnchorChanged && !supportReaction.held;
  const entryContext = (fastExtension || slowExtension || extendedFromSupport)
    ? "Price extended from DCA zone"
    : supportBreakInvalidated || (supportReaction.broken && priceBelowSupport)
      ? "Support broken"
      : supportReaction.positive
        ? "Support reaction confirmed"
        : supportReaction.held
          ? "Support being tested"
          : nearSupport
            ? "Near lower liquidity"
            : "Waiting for lower liquidity";

  const base = {
    // The legacy frontend always appends "below price" whenever lowerZone is
    // present. If live price is above the selected support, that is correct.
    // If price is below it, hide only the display object and let the backend
    // rationale explain the unconfirmed/confirmed break instead. Calculations
    // continue to use nearestSupport and supportReaction normally.
    lowerZone: nearestSupport && !priceBelowSupport ? {
      level: nearestSupport.level,
      distancePct: nearestSupport.distancePct,
      displayDistancePct: supportDisplay.distancePct,
      pricePosition: supportDisplay.position,
      description: supportDisplay.description,
      density: nearestSupport.density,
      label: nearestSupport.label,
    } : null,
    supportDescription: supportDisplay.description,
    // Never let the legacy UI describe a pierced support as a zone that is
    // still "X% below price". The anchor price remains available through
    // supportAnchorLevel/supportDescription, while distance is withheld until
    // price is back above the support or a new zone is confirmed.
    supportDistancePct: priceBelowSupport ? null : supportDisplay.distancePct,
    supportPricePosition: priceBelowSupport ? "Support being tested" : supportDisplay.position,
    liquidityZone: nearestLiquidity ? {
      level: nearestLiquidity.level,
      distancePct: nearestLiquidity.distancePct,
      density: nearestLiquidity.density,
      label: nearestLiquidity.label,
    } : null,
    supportReaction: supportReaction.label,
    pressureLabel: pressure?.label || null,
    pressureBias: pressure?.bias || null,
    entryContext,
    inLowerRange: lowerRange,
    supportAnchorLevel: structuralSupportLevel,
    hardSupportInvalidated: supportBreakInvalidated,
    reclaimedBrokenSupport,
    dcaZoneExpired: zoneTooFarForEntry || staleAnchorCleared,
    newSupportNeedsReaction,
    dcaTier: macro.tier,
    macroZone: macro.zone,
    macroContext: macro.context,
    macroConfluence: macro.confluenceLabels,
  };
  const decorateDca = (result) => ({
    ...sanitizeDcaUserText(sanitizeDcaPresentation(stabilizeDcaOpportunity({
      ...result,
      presentation: getDcaPresentation(
        result.status,
        result.supportReaction || supportReaction.label,
        result.entryContext || entryContext
      ),
    }))),
  });

  if (!hasUsableH4History) {
    // The support reaction cannot be validated, so do not issue a buy tier
    // from the liquidity fallback alone. Preserve DCA state for recovery.
    return sanitizeDcaUserText({
      ...base,
      lowerZone: null,
      liquidityZone: null,
      supportAnchorLevel: undefined,
      supportDescription: "DCA support will be recalculated when market data is available.",
      supportDistancePct: null,
      supportPricePosition: "Data unavailable",
      supportReaction: "Not active",
      entryContext: "Market data unavailable",
      status: "Wait for DCA zone",
      intro: "Reliable local support data is temporarily unavailable.",
      action: "No DCA tranche is recommended until 4H market data recovers.",
      rationale: "The latest support and reaction cannot be validated right now.",
      watch: "A fresh set of completed market candles.",
      dcaDataUnavailable: true,
      presentation: getDcaPresentation("Wait for DCA zone", "Not active", "Market data unavailable"),
    });
  }

  // A shallow move below the active support is a monitoring state, not a new
  // buy zone and not yet a confirmed break. Keep the old anchor and pause new
  // entries until price either reclaims it (then Small DCA can return after
  // the normal reaction checks) or closes decisively below it.
  if (priceBelowSupport && !supportReaction.broken && !supportBreakInvalidated) {
    const stableHasEarnedDcaTier = [
      "Small DCA",
      "Confirmed Small DCA",
      "Strong DCA Zone",
      "Core Accumulation Zone",
    ].includes(DCA_STATE.stableStatus);
    const belowSupportStatus = stableHasEarnedDcaTier ? "Pause DCA" : "Wait for DCA zone";
    return decorateDca({
      ...base,
      status: belowSupportStatus,
      intro: previousSupportLevelText
        ? `Price moved below the previous support at ${previousSupportLevelText}, but the break is not confirmed yet.`
        : "Price moved below the active support, but the break is not confirmed yet.",
      action: belowSupportStatus === "Pause DCA"
        ? "Pause new DCA entries. Wait for a reclaim and confirmed reaction, or for a confirmed break to establish the next lower zone."
        : "Keep the next tranche in reserve while this support is under review. Wait for a reclaim or a new lower zone before adding.",
      rationale: previousSupportLevelText
        ? `Support at ${previousSupportLevelText} is being tested. A wick or shallow drift below the level does not create a new zone.`
        : "Price is slightly below the active support. The zone remains under review until completed candles confirm either a reclaim or a break.",
      watch: "A completed-candle reclaim above support for a possible Small DCA reset, or two decisive closes below it before moving to a lower zone.",
    });
  }

  // Reclaim is actionable immediately. The live price has returned above a
  // recently tested support, so do not leave the old Pause DCA state blocking
  // the small tranche until the next 4H candle closes. The support text stays
  // deliberately cautious because the reclaim is not candle-confirmed yet.
  if (
    (liveSupportReclaim || activeSupportReclaim) &&
    reclaimEntryWindow &&
    !supportReaction.broken &&
    !supportBreakInvalidated
  ) {
    const reclaimLevelText = `$${Math.round(structuralSupportLevel).toLocaleString("en-US")}`;
    return decorateDca({
      ...base,
      status: "Small DCA",
      supportReaction: "Being tested",
      supportDescription: `Support zone at ${reclaimLevelText} is being tested, ${supportDistance.toFixed(1)}% below price.`,
      supportPricePosition: "Support being tested",
      entryContext: "Support being tested",
      reclaimActivation: true,
      intro: "Price has reclaimed the tested support. A small tactical DCA tranche is available while the zone is still being tested.",
      action: "A small predefined tranche can be considered. Keep reserve capital available until the reclaim is confirmed and pressure improves.",
      rationale: `Support at ${reclaimLevelText} is being tested after a live reclaim.`,
      watch: "Whether price holds above the support and confirms the reclaim without renewed downside pressure.",
    });
  }

  // If a liquidation has already produced a meaningful rebound before a
  // normal pivot is visible, allow only a limited Small DCA entry. This closes
  // the V-reversal gap without promoting the move to a confirmed/strong zone.
  if (
    fastReboundCandidate &&
    fastReboundInEntryWindow &&
    !supportBreakInvalidated &&
    (!supportReaction.broken || previousSelloffInvalidated) &&
    (!hasLocalSupport || previousSelloffInvalidated || fastReboundAlignedWithSupport)
  ) {
    const provisionalLevel = fastReboundCandidate.level;
    return decorateDca({
      ...base,
      lowerZone: {
        level: provisionalLevel,
        distancePct: fastReboundCandidate.distancePct,
        displayDistancePct: fastReboundCandidate.distancePct,
        pricePosition: "Provisional support below price",
        description: `A provisional rebound zone near $${Math.round(provisionalLevel).toLocaleString("en-US")} has formed after a sharp sell-off.`,
        density: "Low",
        label: "Tactical rebound zone",
      },
      supportAnchorLevel: provisionalLevel,
      supportDescription: `A provisional rebound zone near $${Math.round(provisionalLevel).toLocaleString("en-US")} has formed after a sharp sell-off.`,
      supportDistancePct: fastReboundCandidate.distancePct,
      supportPricePosition: "Provisional support below price",
      supportReaction: "Tactical rebound",
      entryContext: "Tactical rebound — limited size",
      reboundActivation: true,
      reboundAlignedWithSupport: fastReboundAlignedWithSupport,
      provisionalSupport: true,
      status: "Small DCA",
      intro: "Price has rebounded from a sharp sell-off, but a full structural base is not confirmed yet.",
      action: "Only a small predefined tranche may be considered. Keep most reserve capital available until a proper support reaction forms.",
      rationale: `A fast rebound has lifted price ${fastReboundCandidate.reboundPct.toFixed(1)}% from the recent liquidation low. This is an early tactical read, not a confirmed DCA zone.`,
      watch: "Whether the provisional zone holds and develops into a confirmed local support on completed candles.",
    });
  }

  // A previously confirmed break remains historical evidence even after
  // price reclaims the old level. Do not describe that old level as the
  // current support being broken, and do not let an old reclaimed anchor
  // become a Pause DCA entry. Wait for a new completed-candle support.
  if (reclaimedBrokenSupport) {
    return decorateDca({
      ...base,
      lowerZone: null,
      supportDescription: "No confirmed local support is formed near current price yet.",
      supportDistancePct: null,
      supportPricePosition: "No clear local support",
      entryContext: "Waiting for local support",
      dcaZoneExpired: true,
      status: "Wait for DCA zone",
      intro: "No confirmed local support is formed near current price yet.",
      action: "Keep the next tranche in reserve. Wait for a new local support zone to form before considering a DCA entry.",
      rationale: "The previous support is no longer an active DCA zone. The market needs a closer local base or a fresh reaction first.",
      watch: "A new local support forming near current price, followed by a confirmed reaction and improving pressure.",
    });
  }

  // A distant structural low is not an actionable local DCA zone. Keep the
  // read in a neutral waiting state instead of calling it the nearest zone
  // and showing an 8–10% "support below price" gap.
  if (!hasLocalSupport && hasValidSupport && extendedFromSupport) {
    return decorateDca({
      ...base,
      lowerZone: null,
      supportDescription: "No confirmed local support is formed near current price.",
      supportDistancePct: null,
      supportPricePosition: "No clear local support",
      entryContext: "Waiting for local support",
      status: "Wait for DCA zone",
      intro: "No confirmed local support is formed near current price yet.",
      action: "Keep the next tranche in reserve. Wait for a new local support zone to form before considering a DCA entry.",
      rationale: "The next structural level is too far below price to serve as an active DCA zone. The market needs a closer local base or a fresh reaction first.",
      watch: "A new local support forming between current price and the deeper structural zone, followed by a confirmed reaction.",
    });
  }

  // Do not promote a neutral state to Pause just because price is extended
  // from a structural level that has not produced a DCA signal yet. Keep the
  // state in Wait until a real zone is calculated and confirmed; only then
  // can a later extension move it to Pause.
  if (extensionRead && !pauseEligibleFromStableState) {
    return decorateDca({
      ...base,
      lowerZone: null,
      supportDescription: "No confirmed local support is formed near current price yet.",
      supportDistancePct: null,
      supportPricePosition: "No clear local support",
      entryContext: "Waiting for local support",
      status: "Wait for DCA zone",
      intro: "No confirmed local support is formed near current price yet.",
      action: "Keep the next tranche in reserve. Wait for a new local support zone to form before considering a DCA entry.",
      rationale: "Price is moving away from the visible structural area, but no DCA tier has been confirmed yet. Wait for a closer local base and completed-candle reaction.",
      watch: "A new local support forming near current price, followed by a confirmed reaction and improving pressure.",
    });
  }

  if (extensionRead) {
    return decorateDca({
      ...base,
      status: "Pause DCA",
      intro: "Price is extended from the nearest lower liquidity zone, so adding here would worsen the tactical entry.",
      action: "Do not add a new DCA tranche at this level. Wait for a reset toward support; review any existing tactical tranche separately according to your plan.",
      rationale: `The nearest lower zone is ${Number.isFinite(supportDistance) ? `${supportDistance.toFixed(1)}%` : "not clearly"} away, while price is ${fastExtension || slowExtension ? "extended after a strong move" : "still too far from the tactical zone"}.`,
      watch: "A pullback into lower liquidity, calmer momentum and a confirmed support reaction.",
    });
  }

  if (
    !nearestSupport ||
    (!nearSupport && !confirmedReaction && !heldSupportEntry) ||
    !lowerRange ||
    supportReaction.broken ||
    supportBreakInvalidated ||
    newSupportNeedsReaction
    // Do not cancel Small DCA merely because pressure is still moving price
    // toward the lower support. Cancel on a confirmed break, an expired zone,
    // or a newly selected support that has not proved itself yet.
  ) {
    return decorateDca({
      ...base,
      status: "Wait for DCA zone",
      intro: supportTooClose
        ? "A support zone is visible, but price is still too close to it for a sufficiently asymmetric DCA entry."
        : "Price is not yet giving DCA a sufficiently asymmetric entry. A support level alone is not enough to trigger a buy zone.",
      action: "Keep the next tranche in reserve. Wait for a meaningful lower-range test, a real reaction away from support and improving pressure.",
      rationale: supportBreakInvalidated
        ? previousSupportLevelText
          ? `Previous support at ${previousSupportLevelText} was displaced by a hard move. The old DCA tier is invalidated; wait for a new structural zone and reaction.`
          : "The previous support was displaced by a hard move. The old DCA tier is invalidated; wait for a new structural zone and reaction."
        : supportReaction.broken
        ? previousSupportLevelText
          ? `Previous support at ${previousSupportLevelText} has been decisively lost. No new structural support is confirmed yet, so wait for the next meaningful lower zone.`
          : "The previous support has been decisively lost. No new structural support is confirmed yet, so wait for the next meaningful lower zone."
        : newSupportNeedsReaction
          ? "A new structural support has appeared, but its reaction is not confirmed on completed candles yet. Wait for the zone to prove itself before adding a tranche."
        : priceBelowSupport
          ? previousSupportLevelText
            ? `Price is ${priceBelowSupportDistance.toFixed(1)}% below the previous support at ${previousSupportLevelText}. The break is not confirmed yet, so the zone is being monitored before shifting to the next lower support.`
            : `Price is ${priceBelowSupportDistance.toFixed(1)}% below the previous support. The break is not confirmed yet, so the zone is being monitored before shifting to the next lower support.`
        : !lowerRange
          ? "Price is not in the lower half of its recent range, so the risk/reward is not attractive enough for DCA."
          : supportTooClose
            ? `Support is only ${supportDistance.toFixed(1)}% below price — too close for a clean DCA entry. Wait for either a deeper move to the next meaningful support, or confirmation that this zone holds before adding here.`
          : !nearSupport
            ? "The nearest structural support is either too close to price to create a meaningful discount or too far away to call an active zone."
            : `Downside pressure is ${pressure?.label === "Downside Pull" ? "still dominant" : "not yet confirmed as supportive"}.`,
      watch: supportTooClose
        ? "A deeper test or brief sweep of support, followed by a confirmed reaction and improving pressure."
        : "A lower-range test, a confirmed reaction away from the zone and improving pressure before adding a tranche.",
    });
  }

  const constructivePressure = pressure?.label !== "Downside Pull" && (
    pressure?.bias === "Demand-Dominant" ||
    traps?.shortTrap === "Medium" ||
    traps?.shortTrap === "High"
  );

  if (confirmedReaction && constructivePressure) {
    if (macro.tier === "Core") {
      return decorateDca({
        ...base,
        status: "Core Accumulation Zone",
        intro: "Price is testing a rare higher-timeframe value area where major support and local reaction overlap. This is stronger than a tactical DCA read, but it is still not a signal to commit the full budget at once.",
        action: "A larger core tranche may be considered only within a predefined DCA budget. Keep reserve capital for further volatility and confirmation.",
        rationale: macro.context,
        watch: "Weekly closes holding the macro zone, continued support reaction and no renewed downside pressure.",
      });
    }

    if (macro.tier === "Strong") {
      return decorateDca({
        ...base,
        status: "Strong DCA Zone",
        intro: "Local support is reinforced by a major higher-timeframe value zone. This improves the tactical asymmetry, but the opportunity should still be approached in stages.",
        action: "A measured tranche can be larger than a Small DCA allocation, but keep reserve capital and split the planned budget across further confirmations.",
        rationale: macro.context,
        watch: "The macro zone continuing to hold through weekly closes and the local reaction remaining constructive.",
      });
    }

    return decorateDca({
      ...base,
      status: "Confirmed Small DCA",
      intro: "A lower liquidity zone is being defended and the current reaction is supportive. Confirmation improved, but this remains a small tactical tranche.",
      action: "A small, predefined DCA tranche can be considered here. Keep follow-up capital available instead of treating the confirmation as permission to size up aggressively.",
      rationale: `Support is ${supportReaction.label.toLowerCase()}, while pressure is ${pressure?.label || "balanced"}. This is a tactical reaction read, not a promise of immediate upside.`,
      watch: "Whether price keeps holding the zone and builds stronger follow-through without renewed downside pressure.",
    });
  }

  // A confirmed reaction alone is not enough for the stronger label. If the
  // support reaction is positive but pressure is not yet constructive, keep
  // the opportunity at Small DCA. This makes Confirmed Small DCA harder to
  // earn while the structural stabilizer above keeps it from flickering once
  // it has actually been earned.
  if (confirmedReaction) {
    return decorateDca({
      ...base,
      status: "Small DCA",
      intro: "Support has reacted, but broader pressure is not fully constructive yet. A small tactical tranche may be considered with reserve capital kept back.",
      action: "A small predefined tranche can be considered, but keep follow-up capital available until pressure improves and the reaction develops further.",
      rationale: `Support is ${supportReaction.label.toLowerCase()}, while broader pressure is ${pressure?.label || "still developing"}. The reaction is positive, but the stronger confirmation threshold has not been met yet.`,
      watch: "Whether support continues to hold and broader pressure improves without renewed downside.",
    });
  }

  if (heldSupportEntry) {
    return decorateDca({
      ...base,
      status: "Small DCA",
      intro: "A structural support zone is holding beneath price. A small tactical tranche can be considered while stronger confirmation develops.",
      action: "A small predefined tranche can be considered near the held support. Keep reserve capital for a deeper test or stronger confirmation.",
      rationale: `Structural support is being held ${supportDistance.toFixed(1)}% below price, but the reaction is not yet strong enough for a larger DCA tier.`,
      watch: "Whether support continues to hold and develops a confirmed reaction with improving pressure.",
    });
  }

  // A valid lower support creates a small accumulation window before the
  // support is reached. This is intentionally not dependent on a completed
  // 4H reaction: the user may deploy a small tranche while price approaches
  // the zone, then reserve the next tranche if support breaks.
  if (nearSupport && lowerRange && !supportReaction.broken) {
    return decorateDca({
      ...base,
      status: "Small DCA",
      intro: supportReaction.held
        ? "A structural support zone is being tested and the setup is constructive enough for cautious accumulation."
        : "Price is approaching a structural support zone and the setup is constructive enough for cautious accumulation.",
      action: "A small predefined tranche can be considered while price remains above the lower support. Keep reserve capital in case the zone breaks and the next support becomes the better entry.",
      rationale: `The nearest structural support is ${supportDistance.toFixed(1)}% below price; the current reaction is ${supportReaction.label.toLowerCase()}.`,
      watch: "Whether the lower support holds. A confirmed break should cancel this tranche and shift attention to the next meaningful zone.",
    });
  }

  return decorateDca({
    ...base,
    status: "Wait for DCA zone",
    intro: "The broader market is not purely defensive, but the current price is not giving DCA a strong enough tactical edge.",
    action: "Stay selective and wait for price to approach lower liquidity with a clearer support reaction before adding size.",
    rationale: `Pressure is ${pressure?.label || "mixed"}, while the nearest support reaction remains ${supportReaction.label.toLowerCase()}.`,
    watch: "A cleaner test of lower liquidity and confirmation from price structure.",
  });
}

function getWyckoffEngine(perf7d, perf30d, perf90d, rangePos30, rangePos90, atr14Pct, atr30Pct) {
  let accumulationScore = 0, markupScore = 0, distributionScore = 0, markdownScore = 0;
  accumulationScore += rangePos30 < 45 ? 1.6 : 0;
  accumulationScore += rangePos90 < 50 ? 1.0 : 0;
  accumulationScore += perf30d > -8 && perf30d < 4 ? 1.8 : 0;
  accumulationScore += perf90d < 5 ? 1.0 : 0;
  accumulationScore += atr14Pct < atr30Pct ? 1.2 : 0;
  markupScore += perf30d > 5 ? 2.2 : 0;
  markupScore += perf90d > 8 ? 1.8 : 0;
  markupScore += rangePos30 > 58 ? 1.6 : 0;
  markupScore += rangePos90 > 52 ? 1.0 : 0;
  markupScore += perf7d > 0 ? 0.8 : 0;
  distributionScore += rangePos30 > 68 ? 1.8 : 0;
  distributionScore += perf30d > 6 ? 1.2 : 0;
  distributionScore += perf7d < 0 ? 1.6 : 0;
  distributionScore += atr14Pct > atr30Pct * 0.95 ? 1.0 : 0;
  markdownScore += perf30d < -5 ? 2.2 : 0;
  markdownScore += perf90d < 0 ? 1.8 : 0;
  markdownScore += rangePos30 < 40 ? 1.6 : 0;
  markdownScore += perf7d < 0 ? 0.8 : 0;
  markdownScore += atr14Pct >= atr30Pct ? 1.0 : 0;

  const scored = [
    { phase: "Accumulation", score: accumulationScore, note: "The market looks more like a lower-range absorption environment where supply may be getting processed rather than a clean trend phase." },
    { phase: "Markup", score: markupScore, note: "Momentum, range position and follow-through suggest the market is behaving more like an advancing markup phase." },
    { phase: "Distribution", score: distributionScore, note: "The market is elevated in range position and follow-through is fading, which can fit a distribution-style environment." },
    { phase: "Markdown", score: markdownScore, note: "Negative momentum and weak range position suggest the market is behaving more like a markdown phase than a stable base." },
  ].sort((a, b) => b.score - a.score);

  const best = scored[0], second = scored[1], gap = best.score - second.score;
  const stablePhase = applyWyckoffPhaseConfirmation(best.phase, gap);
  const stableResult = scored.find((item) => item.phase === stablePhase) || best;
  const phasePending = stablePhase !== best.phase;

  let confidence = "Low";
  if (!phasePending) {
    if (gap >= 2.2) confidence = "High";
    else if (gap >= 1.0) confidence = "Medium";
  }

  let stage = "Developing";
  if (stablePhase === "Accumulation") stage = rangePos30 < 28 ? "Early" : rangePos30 < 45 ? "Mature" : "Late";
  else if (stablePhase === "Markup") stage = perf7d > 0 && perf30d > 8 ? "Expanding" : "Early";
  else if (stablePhase === "Distribution") stage = perf7d < 0 ? "Mature" : "Early";
  else if (stablePhase === "Markdown") stage = perf30d < -10 ? "Expanding" : "Early";

  const rangeState = rangePos30 < 35 ? "Lower Range" : rangePos30 > 65 ? "Upper Range" : "Mid Range";
  const momentumState = perf30d > 4 && perf7d > 0 ? "Improving" : perf30d < -4 || perf7d < 0 ? "Weakening" : "Mixed";
  const volatilityState = atr14Pct < atr30Pct ? "Contracting" : atr14Pct > atr30Pct * 1.08 ? "Expanding" : "Stable";

  return {
    phase: stablePhase,
    confidence,
    stage,
    rangeState,
    momentumState,
    volatilityState,
    note: stableResult.note,
    scoreGap: gap,
  };
}

function getFlowReasoning(upsideDistance, downsideDistance, pressureLabel, trapLong, trapShort, wyckoff, atr14Pct, rangePos30) {
  const upsideValue = Number.isFinite(upsideDistance) ? `${upsideDistance.toFixed(2)}%` : "—";
  const downsideValue = Number.isFinite(downsideDistance) ? `${downsideDistance.toFixed(2)}%` : "—";
  const rangeValue = Number.isFinite(rangePos30) ? `${clamp(rangePos30, 0, 100).toFixed(1)}%` : "—";

  return [
    { label: "Nearest Upside Liquidity", value: upsideValue },
    { label: "Nearest Downside Liquidity", value: downsideValue },
    { label: "Pressure Regime", value: pressureLabel || "Mixed" },
    { label: "Long Trap Pressure", value: trapLong || "Medium" },
    { label: "Short Trap Pressure", value: trapShort || "Medium" },
    { label: "Wyckoff State", value: wyckoff || "Neutral" },
    { label: "Short-Term Volatility", value: ofFormatPercent(atr14Pct) },
    { label: "30D Range Position", value: rangeValue},
  ];
}

function getFlowInterpretation(pressureLabel, wyckoffPhase, longTrap, shortTrap) {
  const title = "How to read this signal";
  const phase = wyckoffPhase || "Neutral";
  const pressure = pressureLabel || "Mixed";

  // Two opposing trap readings are a genuine conflict, not a constructive or
  // fragile signal. Keep this ahead of the single-sided trap branches below.
  if (longTrap === "High" && shortTrap === "High") {
    return {
      title,
      flowTone: "Mixed Flow",
      investorRead: "Two-sided crowding",
      confirmationNeed: "Wait for positioning to clear",
      body: "Both long- and short-side crowding are elevated, so the next move can be amplified in either direction. Treat Order Flow as a warning about volatility and wait for one side to lose pressure before sizing a position.",
    };
  }

  if (pressure === "Upside Pull" && (phase === "Accumulation" || phase === "Markup")) {
    return {
      title,
      flowTone: "Constructive Flow",
      investorRead: phase === "Accumulation" ? "Demand building" : "Upside follow-through",
      confirmationNeed: "Market-supportive",
      body: phase === "Accumulation"
        ? "Upside liquidity is attracting price while the broader structure still resembles accumulation. This is a supportive confirmation layer, not proof of an immediate breakout; Market should confirm that the recovery is becoming more durable."
        : "Upside liquidity is attracting price and the broader structure is already behaving more like markup. Follow-through is constructive, but a failed reclaim or renewed long crowding would weaken the read.",
    };
  }

  if (pressure === "Downside Pull" && phase === "Markdown") {
    return {
      title,
      flowTone: "Fragile Flow",
      investorRead: "Sell-off aligned",
      confirmationNeed: "Risk-sensitive",
      body: "Downside liquidity remains more actionable and the broader structure is behaving like markdown. The flow picture is vulnerable, so a support reaction and a change in pressure should appear before treating weakness as a confirmed base.",
    };
  }

  if (longTrap === "High") {
    return {
      title,
      flowTone: "Fragile Flow",
      investorRead: "Crowded upside",
      confirmationNeed: "Wait for cleaner reset",
      body: "Long-side crowding is elevated, which makes late upside entries vulnerable to a shakeout. Even if the broader phase is not markdown, Order Flow is warning that price needs cleaner follow-through or a reset before risk improves.",
    };
  }

  if (shortTrap === "High") {
    return {
      title,
      flowTone: "Constructive Flow",
      investorRead: "Short squeeze risk",
      confirmationNeed: "Needs macro support",
      body: "Short-side crowding is elevated, increasing the chance of a squeeze or local rebound. That can improve timing, but it does not confirm a larger reversal until Market and Intelligence support the move.",
    };
  }

  if (pressure === "Upside Pull") {
    return {
      title,
      flowTone: "Mixed Flow",
      investorRead: "Demand improving, phase not aligned",
      confirmationNeed: "Needs structural confirmation",
      body: `Liquidity is being pulled upward, but the broader structure is still classified as ${phase.toLowerCase()}. This is an early improvement in flow rather than a confirmed recovery; watch for continued support and a phase read that catches up before becoming more aggressive.`,
    };
  }

  if (pressure === "Downside Pull") {
    return {
      title,
      flowTone: "Mixed Flow",
      investorRead: "Downside pressure, base unconfirmed",
      confirmationNeed: "Needs support to hold",
      body: `Downside liquidity is currently more actionable, but the broader structure is ${phase.toLowerCase()} rather than confirmed markdown. The market may still stabilise, so wait for a defended support zone and improving pressure instead of treating the pull as a standalone sell signal.`,
    };
  }

  if (phase === "Accumulation" || phase === "Markup") {
    return {
      title,
      flowTone: "Mixed Flow",
      investorRead: "Structure constructive, flow undecided",
      confirmationNeed: "Needs directional pressure",
      body: `The broader structure is ${phase.toLowerCase()}, but neither side currently has a clear liquidity advantage. This keeps the longer-term backdrop constructive without providing clean timing; wait for pressure to align before increasing exposure.`,
    };
  }

  if (phase === "Distribution" || phase === "Markdown") {
    return {
      title,
      flowTone: "Mixed Flow",
      investorRead: "Structure fragile, flow undecided",
      confirmationNeed: "Needs downside or recovery confirmation",
      body: `The broader structure is ${phase.toLowerCase()}, but current flow is not decisive enough to confirm continuation. Treat rallies carefully and wait for either renewed downside pressure or a clear support reaction before changing risk.`,
    };
  }

  return {
    title,
    flowTone: "Mixed Flow",
    investorRead: "No clear dominance",
    confirmationNeed: "Needs broader confirmation",
    body: "Order Flow is currently balanced and does not provide a clean directional edge. Read it as a confirmation layer alongside Market and Intelligence, not as a standalone buy or sell decision.",
  };
}

function getMarketLink(pressureLabel, wyckoffPhase) {
  if (pressureLabel === "Upside Pull" && (wyckoffPhase === "Accumulation" || wyckoffPhase === "Markup")) return ["Use Market to check whether the broader phase also supports recovery or accumulation.", "Use Intelligence to confirm if Investor Attractiveness remains strong while flow improves.", "Watch whether Risk Level stays constructive as liquidity pressure leans upward."];
  if (pressureLabel === "Downside Pull" || wyckoffPhase === "Markdown") return ["Use Market to confirm whether the cycle still leans toward sell-off risk rather than confirmed recovery.", "Use Intelligence to check whether Risk Level is deteriorating with the weaker flow picture.", "Watch if Investor Bias weakens as downside liquidity remains more actionable."];
  return ["Use Market to confirm whether the macro phase is improving or still mixed.", "Use Intelligence to check whether attractiveness and risk remain aligned with this flow backdrop.", "Treat this screen as the timing layer, not the only layer."];
}

function buildOrderFlowModel(metrics) {
  const performance = [
    {
      label: "7D",
      value: Number.isFinite(metrics.perf7d) ? metrics.perf7d : null,
      sub: metrics.perf7d > 0
        ? "Short-term strength"
        : metrics.perf7d < 0
          ? "Short-term pressure"
          : "Flat short-term",
    },
    {
      label: "30D",
      value: Number.isFinite(metrics.perf30d) ? metrics.perf30d : null,
      sub: metrics.perf30d > 0
        ? "Structure improving"
        : metrics.perf30d < 0
          ? "Sell-off pressure"
          : "Structure mixed",
    },
    {
      label: "90D",
      value: Number.isFinite(metrics.perf90d) ? metrics.perf90d : null,
      sub: metrics.perf90d > 0
        ? "Broader strength"
        : metrics.perf90d < 0
          ? "Broader weakness"
          : "Macro mixed",
    },
    {
      label: "ATR 14",
      value: Number.isFinite(metrics.atr14Pct) ? metrics.atr14Pct : null,
      sub: metrics.atr14Pct > 3.5
        ? "Elevated volatility"
        : metrics.atr14Pct > 2
          ? "Moderate volatility"
          : "Contained volatility",
    },
  ];

  const hasCoreData = [
    metrics.price,
    metrics.high7d,
    metrics.low7d,
    metrics.high30d,
    metrics.low30d,
    metrics.nearTermHigh,
    metrics.nearTermLow,
    metrics.atr14Pct,
    metrics.rangePos30,
  ].every((value) => Number.isFinite(value));

  if (!hasCoreData) {
    const pressure = {
      label: "Mixed",
      score: null,
      note: "Order-flow data is incomplete right now, so this layer is intentionally not forcing a signal.",
    };
    const traps = {
      longTrap: "Medium",
      shortTrap: "Medium",
      crowdedSide: "Balanced",
      longTrapNote: "Long-trap pressure cannot be confirmed with incomplete data.",
      shortTrapNote: "Short-trap pressure cannot be confirmed with incomplete data.",
      crowdedSideNote: "Positioning cannot be classified until enough fresh data is available.",
      note: "Trap pressure cannot be confirmed until enough fresh structure data is available.",
    };
    const wyckoff = {
      phase: "Neutral",
      confidence: "Low",
      note: "Wyckoff state is unavailable until enough valid order-flow inputs are present.",
    };
    const reasoning = getFlowReasoning(null, null, pressure.label, traps.longTrap, traps.shortTrap, wyckoff.phase, null, null);
    const interpretation = getFlowInterpretation(pressure.label, wyckoff.phase, traps.longTrap, traps.shortTrap);
    const marketLink = getMarketLink(pressure.label, wyckoff.phase);

    return {
      ladder: {
        above: [],
        below: [],
        structureLabel: "Balanced",
        structureNote: "Liquidity data is incomplete, so nearby route context is limited right now.",
        bias: "Mixed",
        reactionRisk: "Medium",
      },
      pressure,
      traps,
      wyckoff,
      reasoning,
      interpretation,
      marketLink,
      performance,
    };
  }

  const ladder = buildLiquidityLadder(metrics.price, metrics.high7d, metrics.low7d, metrics.high14d, metrics.low14d, metrics.high30d, metrics.low30d, metrics.high90d, metrics.low90d, metrics.nearTermHigh, metrics.nearTermLow, metrics.atr14Pct);
  const pressure = getPressureResult(ladder.above[0]?.distancePct ?? 999, ladder.below[0]?.distancePct ?? 999, metrics.perf7d, metrics.perf30d, metrics.rangePos30);
  const traps = getTrapEngine(metrics.perf7d, metrics.perf30d, metrics.rangePos30, metrics.shortVolatilityPct);
  const wyckoff = getWyckoffEngine(metrics.perf7d, metrics.perf30d, metrics.perf90d, metrics.rangePos30, metrics.rangePos90, metrics.atr14Pct, metrics.atr30Pct);
  const reasoning = getFlowReasoning(ladder.above[0]?.distancePct, ladder.below[0]?.distancePct, pressure.label, traps.longTrap, traps.shortTrap, wyckoff.phase, metrics.atr14Pct, metrics.rangePos30);
  const interpretation = getFlowInterpretation(pressure.label, wyckoff.phase, traps.longTrap, traps.shortTrap);
  const marketLink = getMarketLink(pressure.label, wyckoff.phase);
  return { ladder, pressure, traps, wyckoff, reasoning, interpretation, marketLink, performance };
}

async function getOrderFlowPayload() {
  const [tickerResult, dailyResult, h4Result] = await Promise.allSettled([
    fetchBinanceTicker24h(),
    // Share the same daily snapshot with Market Data and Market Advanced.
    fetchBinanceKlinesDaily(400),
    fetchBinanceKlines4h(180),
  ]);

  const ticker = tickerResult.status === "fulfilled" ? tickerResult.value : null;
  const dailyRaw = dailyResult.status === "fulfilled" ? dailyResult.value : null;
  const h4Raw = h4Result.status === "fulfilled" ? h4Result.value : null;

  const dataHealth = getDataHealth([
    { name: "ticker", status: ticker ? "live" : "missing" },
    { name: "dailyKlines", status: Array.isArray(dailyRaw) && dailyRaw.length >= 90 ? "live" : "missing" },
    { name: "h4Klines", status: Array.isArray(h4Raw) && h4Raw.length >= 120 ? "live" : "missing" },
  ]);

  const daily = Array.isArray(dailyRaw) ? dailyRaw : [];
  const h4 = Array.isArray(h4Raw) ? h4Raw : [];

  const dailyCloses = daily.map((x) => number(x[4], null)).filter((v) => Number.isFinite(v) && v > 0);
  const dailyHighs = daily.map((x) => number(x[2], null)).filter((v) => Number.isFinite(v) && v > 0);
  const dailyLows = daily.map((x) => number(x[3], null)).filter((v) => Number.isFinite(v) && v > 0);

  const h4Highs = h4.map((x) => number(x[2], null)).filter((v) => Number.isFinite(v) && v > 0);
  const h4Lows = h4.map((x) => number(x[3], null)).filter((v) => Number.isFinite(v) && v > 0);

  const price = number(ticker?.lastPrice, null);
  const change24h = number(ticker?.priceChangePercent, null);

  const prev7d = getCloseAtOffset(dailyCloses, 7);
  const prev30d = getCloseAtOffset(dailyCloses, 30);
  const prev90d = getCloseAtOffset(dailyCloses, 90);

  const high7d = maxOf(dailyHighs.slice(-7));
  const low7d = minOf(dailyLows.slice(-7));
  const high14d = maxOf(dailyHighs.slice(-14));
  const low14d = minOf(dailyLows.slice(-14));
  const high30d = maxOf(dailyHighs.slice(-30));
  const low30d = minOf(dailyLows.slice(-30));
  const high90d = maxOf(dailyHighs.slice(-90));
  const low90d = minOf(dailyLows.slice(-90));

  const h4RangesPct14 = h4.slice(-14).map((candle) => {
    const high = number(candle[2], null);
    const low = number(candle[3], null);
    const close = number(candle[4], null);
    return close > 0 && Number.isFinite(high) && Number.isFinite(low) ? ((high - low) / close) * 100 : null;
  }).filter((v) => Number.isFinite(v));

  const h4RangesPct30 = h4.slice(-30).map((candle) => {
    const high = number(candle[2], null);
    const low = number(candle[3], null);
    const close = number(candle[4], null);
    return close > 0 && Number.isFinite(high) && Number.isFinite(low) ? ((high - low) / close) * 100 : null;
  }).filter((v) => Number.isFinite(v));

  const dailyRangesPct7 = daily.slice(-7).map((candle) => {
    const high = number(candle[2], null);
    const low = number(candle[3], null);
    const close = number(candle[4], null);
    return close > 0 && Number.isFinite(high) && Number.isFinite(low) ? ((high - low) / close) * 100 : null;
  }).filter((v) => Number.isFinite(v));

  const perf7d = percentChange(price, prev7d);
  const perf30d = percentChange(price, prev30d);
  const perf90d = percentChange(price, prev90d);
  const atr14Pct = h4RangesPct14.length ? average(h4RangesPct14) : null;
  const atr30Pct = h4RangesPct30.length ? average(h4RangesPct30) : null;
  const rangePos30 = Number.isFinite(price) && Number.isFinite(high30d) && Number.isFinite(low30d) && high30d > low30d ? ((price - low30d) / (high30d - low30d)) * 100 : null;
  const rangePos90 = Number.isFinite(price) && Number.isFinite(high90d) && Number.isFinite(low90d) && high90d > low90d ? ((price - low90d) / (high90d - low90d)) * 100 : null;
  const nearTermHigh = maxOf(h4Highs.slice(-18));
  const nearTermLow = minOf(h4Lows.slice(-18));
  const shortVolatilityPct = dailyRangesPct7.length ? average(dailyRangesPct7) : null;

  const orderFlow = buildOrderFlowModel({
    price,
    high7d,
    low7d,
    high14d,
    low14d,
    high30d,
    low30d,
    high90d,
    low90d,
    nearTermHigh,
    nearTermLow,
    atr14Pct,
    atr30Pct,
    perf7d,
    perf30d,
    perf90d,
    rangePos30,
    rangePos90,
    shortVolatilityPct,
  });

  return {
    price,
    change24h,
    dataHealth,
    orderFlow,
  };
}

async function getMarketAdvancedPayload() {
  const [tickerResult, weeklyResult, dailyResult, h4Result] = await Promise.allSettled([
    fetchBinanceTicker24h(),
    fetchBinanceKlinesWeekly(260),
    fetchBinanceKlinesDaily(400),
    fetchBinanceKlines4h(180),
  ]);

const ticker = tickerResult.status === "fulfilled" ? tickerResult.value : null;
const weeklyRaw = weeklyResult.status === "fulfilled" ? weeklyResult.value : null;
const dailyRaw = dailyResult.status === "fulfilled" ? dailyResult.value : null;
const h4Raw = h4Result.status === "fulfilled" ? h4Result.value : null;

const dataHealth = getDataHealth([
  {
    name: "ticker",
    status: ticker ? "live" : "missing",
  },
  {
    name: "weeklyKlines",
    status: Array.isArray(weeklyRaw) && weeklyRaw.length >= 200 ? "live" : "missing",
  },
  {
    name: "dailyKlines",
    status: Array.isArray(dailyRaw) && dailyRaw.length >= 365 ? "live" : "missing",
  },
  {
    name: "h4Klines",
    status: Array.isArray(h4Raw) && h4Raw.length >= SCENARIO_4H_WINDOW ? "live" : "missing",
  },
]);

  const weekly = Array.isArray(weeklyRaw) ? weeklyRaw : [];
  const daily = Array.isArray(dailyRaw) ? dailyRaw : [];
  const h4 = Array.isArray(h4Raw) ? h4Raw : [];

  const weeklyHighs = weekly.map((candle) => number(candle[2])).filter((value) => Number.isFinite(value) && value > 0);
  const weeklyLows = weekly.map((candle) => number(candle[3])).filter((value) => Number.isFinite(value) && value > 0);
  const weeklyCloses = weekly.map((candle) => number(candle[4])).filter((value) => Number.isFinite(value) && value > 0);

  const dailyCloses = daily.map((candle) => number(candle[4])).filter((value) => Number.isFinite(value) && value > 0);
  const dailyHighs = daily.map((candle) => number(candle[2])).filter((value) => Number.isFinite(value) && value > 0);
  const dailyLows = daily.map((candle) => number(candle[3])).filter((value) => Number.isFinite(value) && value > 0);

  const price = number(ticker?.lastPrice);
  const change24h = number(ticker?.priceChangePercent);

  const closes52 = weeklyCloses.slice(-52);
  const sortedCloses52 = [...closes52].sort((a, b) => a - b);

  const yearlyHigh = maxOf(weeklyHighs.slice(-52));
  const yearlyLow = minOf(weeklyLows.slice(-52));
  const ath = maxOf(weeklyHighs);
  const drawdown = ath > 0 ? ((price - ath) / ath) * 100 : 0;
  const ma200w = average(weeklyCloses.slice(-200));

  const p20 = getPercentile(sortedCloses52, 0.2);
  const p40 = getPercentile(sortedCloses52, 0.4);
  const p60 = getPercentile(sortedCloses52, 0.6);
  const p80 = getPercentile(sortedCloses52, 0.8);

  const yearlyRange = yearlyHigh - yearlyLow;

  let deepValueUpper = average([
    p20,
    ma200w * 0.95,
    yearlyLow + yearlyRange * 0.22,
  ]);

  let accumulationUpper = average([
    p40,
    ma200w * 1.08,
    yearlyLow + yearlyRange * 0.40,
  ]);

  let fairValueUpper = average([
    p60,
    ma200w * 1.35,
    yearlyLow + yearlyRange * 0.62,
  ]);

  let premiumUpper = average([
    p80,
    ma200w * 1.75,
    yearlyLow + yearlyRange * 0.84,
  ]);

  if (accumulationUpper <= deepValueUpper) accumulationUpper = deepValueUpper * 1.08;
  if (fairValueUpper <= accumulationUpper) fairValueUpper = accumulationUpper * 1.12;
  if (premiumUpper <= fairValueUpper) premiumUpper = fairValueUpper * 1.14;

  const safeZoneUpper = average([
    ma200w * 0.98,
    accumulationUpper,
    yearlyLow + yearlyRange * 0.34,
  ]);

  const strongValueUpper = average([
    ma200w * 0.90,
    deepValueUpper,
    yearlyLow + yearlyRange * 0.24,
  ]);

  const deepValueBuyUpper = average([
    ma200w * 0.80,
    yearlyLow + yearlyRange * 0.16,
  ]);

  const extremeValueUpper = average([
    ath * 0.50,
    ma200w * 0.72,
    yearlyLow + yearlyRange * 0.08,
  ]);

  const panicValueUpper = average([
    ath * 0.30,
    ma200w * 0.58,
    yearlyLow + yearlyRange * 0.03,
  ]);

  const prev7d = getCloseAtOffset(dailyCloses, 7);
  const prev30d = getCloseAtOffset(dailyCloses, 30);
  const prev90d = getCloseAtOffset(dailyCloses, 90);
  const prev180d = getCloseAtOffset(dailyCloses, 180);
  const prev365d = getCloseAtOffset(dailyCloses, 365);

  const marketCycle = buildMarketCyclePayload({
    price,
    change24h,
    yearlyHigh,
    yearlyLow,
    ath,
    drawdown,
    ma200w,
    deepValueUpper,
    accumulationUpper,
    fairValueUpper,
    premiumUpper,
    safeZoneUpper,
    strongValueUpper,
    deepValueBuyUpper,
    extremeValueUpper,
    panicValueUpper,
    h4Klines: h4,
    perf30d: percentChange(price, prev30d),
    perf90d: percentChange(price, prev90d),
    dailyCloses,
    dailyLows,
  });

  return {
    price,
    change24h,
    dataHealth,
    marketCycle,
    yearlyHigh,
    yearlyLow,
    ath,
    drawdown,
    ma200w,
    deepValueUpper,
    accumulationUpper,
    fairValueUpper,
    premiumUpper,
    safeZoneUpper,
    strongValueUpper,
    deepValueBuyUpper,
    extremeValueUpper,
    panicValueUpper,
    perf24h: change24h,
    perf7d: percentChange(price, prev7d),
    perf30d: percentChange(price, prev30d),
    perf90d: percentChange(price, prev90d),
    perf180d: percentChange(price, prev180d),
    perf1y: percentChange(price, prev365d),
    range24hLow: number(ticker?.lowPrice),
    range24hHigh: number(ticker?.highPrice),
    range7dLow: minOf(dailyLows.slice(-7)),
    range7dHigh: maxOf(dailyHighs.slice(-7)),
    range30dLow: minOf(dailyLows.slice(-30)),
    range30dHigh: maxOf(dailyHighs.slice(-30)),
    range90dLow: minOf(dailyLows.slice(-90)),
    range90dHigh: maxOf(dailyHighs.slice(-90)),
    range180dLow: minOf(dailyLows.slice(-180)),
    range180dHigh: maxOf(dailyHighs.slice(-180)),
    range1yLow: minOf(dailyLows.slice(-365)),
    range1yHigh: maxOf(dailyHighs.slice(-365)),
  };
}


// Intelligence screen model moved from frontend. Keep this backend-driven.
function intelFormatCompactMoney(value) {
  if (!Number.isFinite(value)) return "—";
  return new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "USD",
    notation: "compact",
    maximumFractionDigits: 2,
  }).format(value);
}

function intelGetMarketRegime(change24h) {
  if (change24h >= 4) return "Bull Expansion";
  if (change24h <= -4) return "Bear Pressure";
  return "Balanced Regime";
}

function intelGetFlowPulse(buyPressure, sellPressure, change24h) {
  const total = buyPressure + sellPressure;
  const edge = total > 0 ? Math.abs(buyPressure - sellPressure) / total : 0;

  if (buyPressure > sellPressure && edge > 0.12 && change24h > 0) {
    return { label: "Bullish Pulse" };
  }

  if (sellPressure > buyPressure && edge > 0.12 && change24h < 0) {
    return { label: "Bearish Pulse" };
  }

  return { label: "Neutral Pulse" };
}

function intelGetCurrentZone(price, deepValueUpper, accumulationUpper, fairValueUpper, premiumUpper) {
  if (price <= deepValueUpper) return "Deep Value Zone";
  if (price <= accumulationUpper) return "Accumulation Zone";
  if (price <= fairValueUpper) return "Fair Value Zone";
  if (price <= premiumUpper) return "Premium Zone";
  return "Overheated Zone";
}

function intelGetZoneExplanation(zone) {
  if (zone === "Deep Value Zone") return "Bitcoin is in the cheapest part of its broader 52-week structure.";
  if (zone === "Accumulation Zone") return "Bitcoin is in the core long-term accumulation band.";
  if (zone === "Fair Value Zone") return "Bitcoin is in the middle of its broader structure.";
  if (zone === "Premium Zone") return "Bitcoin is above fair value and closer to an expensive area.";
  return "Bitcoin is in the upper extreme of its yearly structure.";
}

function intelGetConfidenceState(confidence) {
  if (confidence >= 78) return { label: "Strong" };
  if (confidence >= 64) return { label: "Confirmed" };
  if (confidence >= 52) return { label: "Building" };
  return { label: "Weak Edge" };
}

function intelGetWhaleSignal({ largeBuyValue, largeSellValue, whaleBuyValue, whaleSellValue, institutionalBuyValue, institutionalSellValue }) {
  const totalLarge = largeBuyValue + largeSellValue;
  const totalWhale = whaleBuyValue + whaleSellValue;
  const totalInstitutional = institutionalBuyValue + institutionalSellValue;
  const totalVisible = totalLarge + totalWhale + totalInstitutional;
  const combinedBuy = largeBuyValue + whaleBuyValue + institutionalBuyValue;
  const combinedSell = largeSellValue + whaleSellValue + institutionalSellValue;
  const combinedTotal = combinedBuy + combinedSell;
  let activity = "Low";
  if (totalVisible >= 300000) activity = "Moderate";
  if (totalVisible >= 1200000) activity = "High";
  if (totalVisible >= 4000000) activity = "Very High";
  let direction = "Balanced";
  if (combinedTotal > 0) {
    if (combinedBuy > combinedSell * 1.15) direction = "Bullish";
    if (combinedSell > combinedBuy * 1.15) direction = "Bearish";
  }
  let confidence = "Low";
  if (combinedTotal > 0) {
    const edge = Math.abs(combinedBuy - combinedSell) / combinedTotal;
    if (edge >= 0.12) confidence = "Medium";
    if (edge >= 0.28) confidence = "High";
  }
  let flowStrength = "Weak";
  if (combinedTotal >= 100000) flowStrength = "Moderate";
  if (combinedTotal >= 500000) flowStrength = "Strong";
  if (combinedTotal >= 1500000) flowStrength = "Aggressive";

  if (activity === "Low" && confidence === "High") {
    confidence = combinedTotal >= 100000 ? "Medium" : "Low";
  }

  const isIsolatedLargeTrade = activity === "Low" && combinedTotal > 0;

  let label = "Low Big-Player Activity";
  let note = "Big players are quiet overall. A few larger trades can appear, but this is still a low-signal environment rather than a strong whale move.";
  if (isIsolatedLargeTrade) {
    label = "Isolated Large Trade";
    note = "One or a few larger trades appeared, but overall big-player activity is still low. Treat this as isolated flow, not sustained whale participation.";
  }
  if (direction === "Bullish" && activity !== "Low") {
    label = "Buy-Side Big-Player Flow";
    note = "Visible big-player activity leans to the buy side. This suggests stronger participation, but it still needs confirmation from broader structure.";
  } else if (direction === "Bearish" && activity !== "Low") {
    label = "Sell-Side Big-Player Flow";
    note = "Visible big-player activity leans to the sell side. This weakens the short-term backdrop and raises caution.";
  } else if (activity !== "Low") {
    label = "Balanced Big-Player Flow";
    note = "Large buyers and large sellers are active, but neither side has clear dominance yet. This is neutral, not automatically bearish.";
  }
  const buyValueText = combinedBuy > 0 ? intelFormatCompactMoney(combinedBuy) : "Low visible flow";
  const sellValueText = combinedSell > 0 ? intelFormatCompactMoney(combinedSell) : "Low visible flow";
  const ratioText = combinedTotal > 0 ? `
${((combinedBuy / combinedTotal) * 100).toFixed(1)}% buy share`.trim() : "No meaningful ratio yet";
  const dominantDifference = Math.abs(combinedBuy - combinedSell);
  const dominantSideText = combinedTotal <= 0 ? "No dominant side" : direction === "Bullish" ? "Buy-side edge" : direction === "Bearish" ? "Sell-side edge" : "Balanced large prints";
  const dominantFlowText = combinedTotal <= 0 ? "No meaningful large-flow dominance yet" : direction === "Balanced" ? "Large buy and sell activity are close to balanced" : `
${intelFormatCompactMoney(dominantDifference)} difference between visible large buys and sells`.trim();
  return {
    label, activity, direction, confidence, flowStrength,
    largeFlow: totalLarge > 0 ? `
${intelFormatCompactMoney(totalLarge)} visible`.trim() : "No strong large-flow sample",
    whaleFlow: totalWhale > 0 ? `
${intelFormatCompactMoney(totalWhale)} whale prints`.trim() : "No clear whale prints",
    institutionalFlow: totalInstitutional > 0 ? `
${intelFormatCompactMoney(totalInstitutional)} institutional-sized prints`.trim() : "No visible institutional prints",
    buyValueText, sellValueText, ratioText, dominantSideText, dominantFlowText, note,
  };
}

function intelGetRiskState(currentZone, regime, whaleLabel, zoneScoreHint, stableBiasLabel, flowPulseLabel) {
  const expensiveZone = currentZone === "Premium Zone" || currentZone === "Overheated Zone";
  const cheapZone = currentZone === "Deep Value Zone" || currentZone === "Accumulation Zone";
  const hostileWhaleFlow = ["Sell-Side Big-Player Flow", "Whale Distribution"].includes(whaleLabel);
  const weakParticipation =
    flowPulseLabel === "Bearish Pulse" ||
    ["Low Big-Player Activity", "Isolated Large Trade", "Low Whale Activity"].includes(whaleLabel) ||
    stableBiasLabel === "Neutral Bias";

  if (expensiveZone && (hostileWhaleFlow || regime === "Bull Expansion" || stableBiasLabel === "Distribution Risk")) return "Late Pump Risk";

  // Accumulation Opportunity should be earned by both price location and participation quality.
  // Deep Value can still become an opportunity under stress, but only when the score is clearly high.
  const cleanAccumulationOpportunity =
    zoneScoreHint >= 7.6 &&
    cheapZone &&
    stableBiasLabel === "Accumulation Bias" &&
    !hostileWhaleFlow &&
    !weakParticipation;

  const deepValueStressOpportunity =
    zoneScoreHint >= 8.25 &&
    currentZone === "Deep Value Zone" &&
    stableBiasLabel === "Accumulation Bias" &&
    !hostileWhaleFlow &&
    !weakParticipation;

  if (cleanAccumulationOpportunity || deepValueStressOpportunity) return "Accumulation Opportunity";
  if (expensiveZone) return "Elevated Risk";
  if (cheapZone) {
    if (weakParticipation) return "Constructive but Fragile";
    return "Constructive Structure";
  }
  if (stableBiasLabel === "Distribution Risk" || hostileWhaleFlow) return "Watchful Structure";
  return "Neutral Structure";
}

function intelGetRiskLevelDetailed(riskState, currentZone, stableBiasLabel, whaleLabel) {
  if (riskState === "Late Pump Risk") return "High Risk";
  if (riskState === "Elevated Risk") return "Medium–High Risk";
  if (riskState === "Watchful Structure") return "Medium Risk";
  if (riskState === "Neutral Structure") return stableBiasLabel === "Distribution Risk" || ["Sell-Side Big-Player Flow", "Whale Distribution"].includes(whaleLabel) ? "Medium–High Risk" : "Medium Risk";
  if (riskState === "Accumulation Opportunity") {
    const confirmedAccumulationFlow = ["Buy-Side Big-Player Flow", "Whale Accumulation"].includes(whaleLabel);
    return currentZone === "Deep Value Zone" && confirmedAccumulationFlow
      ? "Low Risk"
      : "Low–Medium Risk";
  }
  if (riskState === "Constructive but Fragile") return "Low–Medium Risk";
  if (riskState === "Constructive Structure") return currentZone === "Deep Value Zone" && ["Buy-Side Big-Player Flow", "Whale Accumulation"].includes(whaleLabel) ? "Low Risk" : "Low–Medium Risk";
  return "Medium Risk";
}

// Adds a narrow short-term extension overlay without rewriting the structural thesis.
// A violent upside move can make timing materially worse even while long-term value
// remains constructive. This only raises the risk floor / early warning; it does not
// force the core Risk State into Elevated Risk or Late Pump Risk by itself.
function intelGetPriceExtensionRisk(change24h, currentZone) {
  const ch24 = Number(change24h);
  const inValueZone = currentZone === "Deep Value Zone" || currentZone === "Accumulation Zone";

  if (!Number.isFinite(ch24) || ch24 < 5) {
    return { active: false, severity: "None", warningScore: 0, riskFloor: null };
  }

  if (ch24 >= 9) {
    return { active: true, severity: "Extreme", warningScore: 3, riskFloor: "Medium Risk" };
  }

  if (ch24 >= 6) {
    return {
      active: true,
      severity: "Strong",
      warningScore: inValueZone ? 2 : 3,
      riskFloor: "Medium Risk",
    };
  }

  if (!inValueZone) {
    return { active: true, severity: "Moderate", warningScore: 1, riskFloor: "Medium Risk" };
  }

  return { active: false, severity: "None", warningScore: 0, riskFloor: null };
}

function intelApplyRiskLevelFloor(baseRiskLevel, riskFloor) {
  if (!riskFloor) return baseRiskLevel;
  return getRiskLevelRank(baseRiskLevel) >= getRiskLevelRank(riskFloor)
    ? baseRiskLevel
    : riskFloor;
}

function intelGetAttractivenessBreakdown(price, ma200w, riskLevel, currentZone, stableBiasLabel, whaleLabel) {
  let structureScore = 0, riskScore = 0, momentumScore = 0, rangeScore = 0, participationScore = 0;
  if (currentZone === "Deep Value Zone") structureScore = 3.4;
  if (currentZone === "Accumulation Zone") structureScore = 2.8;
  if (currentZone === "Fair Value Zone") structureScore = 1.7;
  if (currentZone === "Premium Zone") structureScore = 0.7;
  if (currentZone === "Overheated Zone") structureScore = 0.2;
  if (riskLevel === "Low Risk") riskScore = 1.6;
  if (riskLevel === "Low–Medium Risk") riskScore = 1.0;
  if (riskLevel === "Medium Risk") riskScore = 0.2;
  if (riskLevel === "Medium–High Risk") riskScore = -0.9;
  if (riskLevel === "High Risk") riskScore = -1.8;
  if (ma200w > 0) {
    const ratio = price / ma200w;
    if (ratio < 1.0) rangeScore = 1.55;
    else if (ratio < 1.15) rangeScore = 1.15;
    else if (ratio < 1.35) rangeScore = 0.8;
    else if (ratio < 1.6) rangeScore = 0.1;
    else rangeScore = -0.8;
    if (ratio > 1.9) momentumScore = -1.4;
    else if (ratio > 1.7) momentumScore = -0.8;
  }
  if (stableBiasLabel === "Accumulation Bias") participationScore += 0.4;
  if (stableBiasLabel === "Distribution Risk") participationScore -= 0.5;
  if (["Buy-Side Big-Player Flow", "Whale Accumulation"].includes(whaleLabel)) participationScore += 0.3;
  if (["Sell-Side Big-Player Flow", "Whale Distribution"].includes(whaleLabel)) participationScore -= 0.4;
  if (["Low Big-Player Activity", "Isolated Large Trade", "Low Whale Activity"].includes(whaleLabel)) participationScore -= 0.1;
  const confirmedAccumulationFlow = ["Buy-Side Big-Player Flow", "Whale Accumulation"].includes(whaleLabel);
  const earnedHighScoreBonus =
    currentZone === "Deep Value Zone" &&
    riskLevel === "Low Risk" &&
    stableBiasLabel === "Accumulation Bias" &&
    confirmedAccumulationFlow
      ? 0.45
      : 0;
  const total = clamp(structureScore + riskScore + rangeScore + momentumScore + participationScore + earnedHighScoreBonus, 1.5, 8.8);
  return { total: Number(total.toFixed(1)), structureScore: Number(structureScore.toFixed(1)), riskScore: Number(riskScore.toFixed(1)), rangeScore: Number(rangeScore.toFixed(1)), momentumScore: Number(momentumScore.toFixed(1)), participationScore: Number(participationScore.toFixed(1)) };
}

function intelGetAttractivenessLabel(score) {
  if (score >= 8.5) return "Very Attractive";
  if (score >= 7) return "Attractive";
  if (score >= 5) return "Balanced";
  if (score >= 3) return "Selective";
  return "Unattractive";
}

function intelGetShortTermRegime(change24h, buyPressure, sellPressure, whaleDirection) {
  const flowEdge = Math.abs(buyPressure - sellPressure) / (buyPressure + sellPressure || 1);
  if (change24h > 2 && flowEdge > 0.15 && whaleDirection === "Bullish") return "Bullish";
  if (change24h < -2 && flowEdge > 0.15 && whaleDirection === "Bearish") return "Bearish";
  if (change24h > 1) return "Bullish";
  if (change24h < -1) return "Bearish";
  return "Neutral";
}

function intelGetMediumTermRegime(
  zone,
  whaleDirection,
  zoneScore,
  stableBiasLabel,
  riskState,
  flowPulseLabel = "Neutral Pulse",
  shortTermRegime = "Neutral"
) {
  const inValueZone = zone === "Deep Value Zone" || zone === "Accumulation Zone";
  const isAccumulationZone = zone === "Accumulation Zone";
  const isDeepValueZone = zone === "Deep Value Zone";
  const bearishPressure =
    flowPulseLabel === "Bearish Pulse" ||
    shortTermRegime === "Bearish" ||
    whaleDirection === "Bearish";

  const bullishRecoveryQuality =
    stableBiasLabel === "Accumulation Bias" &&
    whaleDirection === "Bullish" &&
    flowPulseLabel !== "Bearish Pulse" &&
    shortTermRegime !== "Bearish" &&
    riskState === "Accumulation Opportunity";

  const confirmedBearishDeterioration =
    bearishPressure &&
    (
      riskState === "Elevated Risk" ||
      riskState === "Late Pump Risk" ||
      riskState === "Watchful Structure" ||
      riskState === "Constructive but Fragile"
    ) &&
    zoneScore < 5.8;

  const severeBearishDeterioration =
    (flowPulseLabel === "Bearish Pulse" && shortTermRegime === "Bearish") ||
    (whaleDirection === "Bearish" && shortTermRegime === "Bearish");

  // Main defensive rule: in Accumulation Zone, a bearish short-term layer should
  // not be neutralized just because valuation/attractiveness improved. It can
  // only relax after real accumulation recovery appears.
  const accumulationZoneDefensiveBreak =
    isAccumulationZone &&
    shortTermRegime === "Bearish" &&
    !bullishRecoveryQuality &&
    (
      flowPulseLabel === "Bearish Pulse" ||
      whaleDirection !== "Bullish" ||
      riskState === "Constructive but Fragile" ||
      riskState === "Watchful Structure" ||
      riskState === "Elevated Risk" ||
      zoneScore <= 7.1
    );

  const deepValuePanicBreak =
    isDeepValueZone &&
    severeBearishDeterioration &&
    stableBiasLabel !== "Accumulation Bias" &&
    riskState !== "Accumulation Opportunity";

  // Deep Value is attractive long-term, but it is not medium-term recovery by itself.
  // If short-term is still Bearish and there is no real accumulation recovery,
  // keep medium-term defensive instead of relaxing back to Transition from valuation alone.
  const deepValueDefensiveBreak =
    isDeepValueZone &&
    shortTermRegime === "Bearish" &&
    !bullishRecoveryQuality &&
    riskState !== "Accumulation Opportunity" &&
    (
      flowPulseLabel === "Bearish Pulse" ||
      whaleDirection !== "Bullish" ||
      riskState === "Constructive but Fragile" ||
      riskState === "Watchful Structure" ||
      riskState === "Elevated Risk" ||
      zoneScore <= 7.4
    );

  if (
    confirmedBearishDeterioration ||
    accumulationZoneDefensiveBreak ||
    deepValuePanicBreak ||
    deepValueDefensiveBreak ||
    (
      bearishPressure &&
      !inValueZone &&
      riskState !== "Accumulation Opportunity"
    )
  ) {
    return "Distribution Phase";
  }

  const confirmedAccumulation =
    inValueZone &&
    bullishRecoveryQuality;

  if (confirmedAccumulation) return "Accumulation Phase";

  if (
    zoneScore >= 7.4 &&
    stableBiasLabel === "Accumulation Bias" &&
    whaleDirection === "Bullish" &&
    flowPulseLabel !== "Bearish Pulse" &&
    shortTermRegime !== "Bearish" &&
    riskState === "Accumulation Opportunity"
  ) {
    return "Re-Accumulation";
  }

  if (inValueZone) {
    return "Transition Phase";
  }

  if (
    zone === "Fair Value Zone" ||
    stableBiasLabel === "Neutral Bias" ||
    riskState === "Watchful Structure" ||
    riskState === "Constructive but Fragile"
  ) {
    return "Transition Phase";
  }

  return "Distribution Phase";
}

function intelGetLongTermRegime(price, ma200w, zone) {
  if (ma200w <= 0) return "Neutral";
  const ratio = price / ma200w;
  if (ratio < 1.1 && zone !== "Overheated Zone") return "Long-Term Accumulation";
  if (ratio < 1.6) return "Growth Structure";
  return "Overextended Cycle";
}

function intelGetEarlyRiskWarning(riskLevel, riskState, stableBiasLabel, whaleLabel, shortTermRegime, currentZone, priceExtensionRisk = null) {
  let warningScore = 0;
  if (riskLevel === "Medium Risk") warningScore += 1;
  if (riskLevel === "Medium–High Risk") warningScore += 2;
  if (riskLevel === "High Risk") warningScore += 3;
  if (riskState === "Elevated Risk") warningScore += 1;
  if (riskState === "Late Pump Risk") warningScore += 2;
  if (stableBiasLabel === "Distribution Risk") warningScore += 2;
  if (["Sell-Side Big-Player Flow", "Whale Distribution"].includes(whaleLabel)) warningScore += 1;
  if (shortTermRegime === "Bearish") warningScore += 1;
  if (currentZone === "Premium Zone") warningScore += 1;
  if (currentZone === "Overheated Zone") warningScore += 2;
  if (currentZone === "Deep Value Zone" || currentZone === "Accumulation Zone") warningScore -= 1;
  if (priceExtensionRisk?.active) warningScore += Number(priceExtensionRisk.warningScore || 0);
  if (warningScore <= 1) return { label: "Risk Stable", strength: "Low", note: "The environment does not currently show strong early deterioration signals. Risk still exists, but the broader structure is not flashing a clear warning yet." };
  if (warningScore <= 3) return { label: "Risk Rising", strength: "Medium", note: "Some early signs of structural weakening are appearing. This is not a full breakdown signal, but it does suggest that risk is starting to build beneath the surface." };
  return { label: "Risk Active", strength: "High", note: "Multiple inputs now suggest that market risk is no longer only theoretical. The environment is becoming less supportive and downside sensitivity is more relevant." };
}

function intelGetLinkToMarket(riskLevel, currentZone, stableBiasLabel, warningLabel) {
  if ((currentZone === "Deep Value Zone" || currentZone === "Accumulation Zone") && stableBiasLabel === "Accumulation Bias" && warningLabel === "Risk Stable") return ["Use Market to confirm that the broader phase still supports accumulation rather than renewed sell-off pressure.", "Check whether the current Market scenario still points to bottom-building or constructive recovery conditions.", "Watch if Market value zones continue to support the current attractiveness reading."];
  if (riskLevel === "Medium–High Risk" || riskLevel === "High Risk" || warningLabel === "Risk Active") return ["Use Market to confirm whether the broader cycle is shifting toward renewed downside or late-cycle risk.", "Check whether the Market Scenario Engine is weakening the current investment thesis.", "Watch if macro support levels in Market are still holding or starting to fail."];
  return ["Use Market to confirm whether the broader phase supports this intelligence reading or still remains mixed.", "Check whether the Market scenario still aligns with the current risk and attractiveness profile.", "Watch if macro structure in Market is strengthening enough to validate this environment."];
}

function intelGetIntelligenceComment(regime, bias, risk, zone, score) {
  if (risk === "Late Pump Risk") return "Price is high in structure while participation quality is weakening.";
  if (risk === "Accumulation Opportunity") return "Structure, price location and stronger participation are aligned positively.";
  if (zone === "Fair Value Zone" && bias === "Neutral Bias") return "BTC is in a balanced area of the cycle. Better for patience than aggression.";
  if (score >= 8) return "Current structure looks attractive for long-term investors.";
  if (score <= 3) return "Current structure looks expensive relative to the medium-term framework.";
  if (regime === "Bull Expansion") return "Momentum is constructive, but structure still matters more than hype.";
  return "Focus on price location first, then on participation quality.";
}


function intelGetMarketRegimeMeaning(regime, flowPulseLabel, shortTermRegime) {
  if (regime === "Bull Expansion") {
    if (flowPulseLabel === "Bullish Pulse") {
      return "Price and live participation are expanding together. The environment is supportive, but entry quality still depends on valuation and risk.";
    }
    if (flowPulseLabel === "Bearish Pulse") {
      return "Price remains in expansion, but live participation has weakened. Momentum is still positive, though the move has less confirmation than the headline regime suggests.";
    }
    return "Price is expanding, but live participation is mixed. The backdrop is constructive without offering a fully confirmed short-term edge.";
  }

  if (regime === "Bear Pressure") {
    if (flowPulseLabel === "Bearish Pulse" || shortTermRegime === "Bearish") {
      return "Price pressure and short-term participation are aligned to the downside. Capital preservation matters more until selling pressure begins to stabilize.";
    }
    if (flowPulseLabel === "Bullish Pulse") {
      return "The broader environment is still under pressure, while live buying is attempting to stabilize the move. This is an early response, not yet a confirmed recovery.";
    }
    return "The market remains under pressure, but live participation is mixed rather than decisively bearish. Confirmation is still needed before treating the weakness as resolved.";
  }

  if (flowPulseLabel === "Bullish Pulse" && shortTermRegime === "Bullish") {
    return "The broader environment is balanced, while short-term participation leans constructive. This can improve the setup, but it is not the same as a confirmed expansion regime.";
  }
  if (flowPulseLabel === "Bearish Pulse" && shortTermRegime === "Bearish") {
    return "The broader environment is balanced, but short-term participation has turned defensive. The setup is not structurally broken, though near-term pressure deserves respect.";
  }
  return "The market is balanced and neither side has a decisive edge. Patience is more useful than forcing a directional conclusion.";
}

function intelGetInvestmentOutlookMeaning(stableBias, confidenceState, flowPulse) {
  const biasLabel = stableBias?.label || "Neutral Bias";
  const confidenceLabel = confidenceState?.label || "Weak Edge";
  const flowLabel = flowPulse?.label || "Neutral Pulse";

  if (biasLabel === "Accumulation Bias") {
    if (flowLabel === "Bullish Pulse") {
      return confidenceLabel === "Strong" || confidenceLabel === "Confirmed"
        ? "The broader accumulation bias is supported by constructive live participation. The setup has confirmation, but disciplined entries still matter more than chasing."
        : "The broader setup favors accumulation and live flow is improving, but conviction is still developing. Treat this as constructive rather than fully confirmed.";
    }
    if (flowLabel === "Bearish Pulse") {
      return "The broader setup still favors accumulation, but current live flow is working against it. Long-term value may remain intact while short-term timing stays fragile.";
    }
    return "The broader setup favors patient accumulation, while live participation remains mixed. The thesis is constructive, but stronger flow would improve conviction.";
  }

  if (biasLabel === "Distribution Risk") {
    if (flowLabel === "Bearish Pulse") {
      return "The broader bias and current live flow both favor caution. Risk control should take priority until participation and structure begin to improve.";
    }
    if (flowLabel === "Bullish Pulse") {
      return "Live buying has improved, but the broader bias still favors risk control. The bounce is not enough by itself to overturn the wider distribution risk.";
    }
    return "The broader setup favors risk control and live participation is not strong enough to challenge that view. Patience is preferable to adding exposure aggressively.";
  }

  if (flowLabel === "Bullish Pulse") {
    return "The broader investor bias is neutral, while live participation leans positive. This is an improving short-term signal, but not yet a durable accumulation thesis.";
  }
  if (flowLabel === "Bearish Pulse") {
    return "The broader investor bias is neutral, while live participation leans defensive. The setup calls for patience until flow and structure provide a clearer edge.";
  }
  return "Both the broader bias and live participation are mixed. There is no strong reason to force exposure or risk reduction from this block alone.";
}

function intelGetRiskOutlookMeaning({
  riskState,
  riskLevel,
  earlyRisk,
  currentZone,
  whaleSignal,
  shortTermRegime,
  priceExtensionRisk,
}) {
  const warningLabel = earlyRisk?.label || "Risk Stable";
  const whaleLabel = whaleSignal?.label || "Low Big-Player Activity";

  if (riskState === "Late Pump Risk") {
    return warningLabel === "Risk Active"
      ? "Price is extended in structure while multiple warning inputs are active. The risk is not only theoretical, so protecting capital matters more than chasing upside."
      : "Price is extended in structure and the setup is vulnerable to late-cycle weakness. Even without a fully active warning, the margin for error is small.";
  }

  if (riskState === "Elevated Risk") {
    return warningLabel === "Risk Active" || warningLabel === "Risk Rising"
      ? "The market is expensive enough for downside sensitivity to matter, and early warning inputs are confirming that risk is building. New exposure requires tighter selectivity."
      : "The setup carries elevated structural risk because price is no longer in a favorable value area. Warnings are contained for now, but the risk profile remains asymmetric.";
  }

  if (riskState === "Watchful Structure") {
    if (whaleLabel === "Sell-Side Big-Player Flow" || shortTermRegime === "Bearish") {
      return "The broader structure is not fully broken, but sell-side participation or bearish short-term pressure is weakening the setup. Risk is manageable only while deterioration remains contained.";
    }
    return "The setup is neither clearly constructive nor decisively broken. Risk remains moderate because confirmation is weak and the market still needs a cleaner structural signal.";
  }

  if (riskState === "Constructive but Fragile") {
    if (priceExtensionRisk?.active && (warningLabel === "Risk Rising" || warningLabel === "Risk Active")) {
      return "Price location remains constructive, but the upside move is becoming stretched and timing risk has increased. Long-term value can remain intact while chasing the current impulse becomes less forgiving.";
    }
    if (warningLabel === "Risk Rising" || warningLabel === "Risk Active") {
      return "Price location remains constructive, but weak participation and rising warning signals make the setup fragile. The value case is still present, while timing risk has increased.";
    }
    return "Price location remains constructive, but participation is not strong enough to remove fragility. Risk is contained for now, though the setup still needs confirmation.";
  }

  if (riskState === "Constructive Structure") {
    if (warningLabel === "Risk Stable") {
      return "Price location and the broader structure remain supportive, while early deterioration signals are limited. The setup is constructive without being risk-free.";
    }
    return "The structure remains constructive, but early warning inputs are beginning to rise. The thesis still holds, though confirmation should be monitored more closely.";
  }

  if (riskState === "Accumulation Opportunity") {
    if (warningLabel === "Risk Stable") {
      return "Price location, structure and participation are aligned well enough to create a lower-risk accumulation environment. The opportunity is favorable, but position sizing still matters.";
    }
    return "The market remains in a favorable accumulation area, but early warning inputs have not fully cleared. The opportunity is attractive with more timing risk than the headline state suggests.";
  }

  if (riskState === "Neutral Structure") {
    return warningLabel === "Risk Active"
      ? "The broader structure is neutral, but active warning inputs raise downside sensitivity. The environment is not decisively bearish, though caution is justified."
      : "The broader structure is neutral and risk is moderate. There is no strong breakdown signal, but there is also no clear reason to treat the setup as low risk.";
  }

  return `The current setup is classified as ${riskState} with ${riskLevel}. Risk should be read together with price location, participation and early warning conditions.`;
}

function intelGetStructuralOutlookMeaning({
  shortTermRegime,
  mediumTermRegime,
  longTermRegime,
  currentZone,
}) {
  const shortBearish = shortTermRegime === "Bearish";
  const shortBullish = shortTermRegime === "Bullish";
  const mediumDefensive = mediumTermRegime === "Distribution Phase";
  const mediumConstructive =
    mediumTermRegime === "Accumulation Phase" ||
    mediumTermRegime === "Re-Accumulation";
  const longExtended = longTermRegime === "Overextended Cycle";
  const inValue =
    currentZone === "Deep Value Zone" ||
    currentZone === "Accumulation Zone";
  const expensive =
    currentZone === "Premium Zone" ||
    currentZone === "Overheated Zone";

  if (mediumDefensive && shortBearish) {
    if (inValue) {
      return "Price is in a favorable long-term zone, but short- and medium-term structure remain defensive. Valuation is improving faster than confirmation.";
    }
    return "Short- and medium-term structure are aligned defensively. The market needs stabilization before the broader framework can be treated as constructive.";
  }

  if (mediumConstructive && !shortBearish) {
    if (inValue) {
      return "The market is in a favorable value zone and medium-term structure is improving. Short-term conditions are not working against the broader accumulation case.";
    }
    return "Medium-term structure is constructive and short-term conditions are supportive, but price is no longer in the strongest value area.";
  }

  if (longExtended && expensive) {
    return "The long-term cycle is extended and price sits in an expensive structural zone. Even supportive short-term action carries a smaller margin for error.";
  }

  if (shortBullish && mediumTermRegime === "Transition Phase") {
    return "Short-term conditions are improving, while medium-term structure is still transitional. The move is constructive, but broader confirmation has not arrived yet.";
  }

  if (shortBearish && mediumTermRegime === "Transition Phase") {
    return inValue
      ? "Short-term pressure remains bearish, while medium-term structure is transitional inside a favorable value zone. The long-term location is improving before timing has stabilized."
      : "Short-term pressure is bearish and medium-term structure remains transitional. The market has not yet produced a clean structural recovery.";
  }

  if (inValue) {
    return "Price is in a favorable long-term zone, but timeframe alignment is still mixed. The location is constructive while timing remains selective.";
  }

  if (expensive) {
    return "Price is in an expensive structural zone and timeframe alignment is mixed. Upside can continue, but the setup offers less protection if momentum weakens.";
  }

  return "Timeframes are not fully aligned and price sits near the middle of its broader structure. The environment is balanced rather than decisively attractive or defensive.";
}

function intelMapBiasLabel(backendBias) {
  if (backendBias === "Accumulation" || backendBias === "Accumulation Bias" || backendBias === "Deep Value") return "Accumulation Bias";
  if (backendBias === "Distribution Risk") return "Distribution Risk";
  return "Neutral Bias";
}

function intelBuildStableBiasModel({ backendBias, stableConfidence, pendingBias, pendingBiasCount }) {
  const mappedLabel = intelMapBiasLabel(backendBias);
  const pendingLabel = pendingBias ? intelMapBiasLabel(pendingBias) : null;
  const state = pendingLabel && pendingLabel !== mappedLabel ? "Building" : "Stable";
  const confidence = clamp(Math.round(stableConfidence || 58), 42, 88);
  return {
    label: mappedLabel,
    confidence,
    state,
    pendingLabel,
    pendingCount: pendingBiasCount || 0,
  };
}

// Canonical Intelligence API model. Keep only fields rendered by the app or
// required for cross-screen meaning. Internal scoring and stabilization details
// stay on the server instead of leaking into the client payload.
//
// Stable UI labels emitted by this model:
// - Flow Pulse: Bullish Pulse | Neutral Pulse | Bearish Pulse
// - Confidence: Strong | Confirmed | Building | Weak Edge
// - Whale Activity: Low | Moderate | High | Very High
// - Whale Direction: Bullish | Balanced | Bearish
// - Whale Confidence: Low | Medium | High
// - Flow Strength: Weak | Moderate | Strong | Aggressive
// The frontend owns presentation colors; the backend owns only canonical meaning.
function buildIntelligenceModel(payload) {
  const { price, change24h, buyPressure, sellPressure, largeBuyValue, largeSellValue, whaleBuyValue, whaleSellValue, institutionalBuyValue, institutionalSellValue, yearlyHigh, yearlyLow, ma200w, deepValueUpper, accumulationUpper, fairValueUpper, premiumUpper, rawInvestorAttractiveness, investorBias, stableBiasConfidence, flowScore, whaleScore, institutionalScore, pendingBias, pendingBiasCount } = payload;
  const regime = intelGetMarketRegime(change24h);
  const flowPulse = intelGetFlowPulse(buyPressure, sellPressure, change24h);
  const stableBias = intelBuildStableBiasModel({ backendBias: investorBias, stableConfidence: stableBiasConfidence, pendingBias, pendingBiasCount });
  const confidenceState = intelGetConfidenceState(stableBias.confidence);
  const whaleSignal = intelGetWhaleSignal({ largeBuyValue, largeSellValue, whaleBuyValue, whaleSellValue, institutionalBuyValue, institutionalSellValue });
  const currentZone = intelGetCurrentZone(price, deepValueUpper, accumulationUpper, fairValueUpper, premiumUpper);
  const preliminaryRiskState = intelGetRiskState(currentZone, regime, whaleSignal.label, rawInvestorAttractiveness, stableBias.label, flowPulse.label);
  const preliminaryRiskLevel = intelGetRiskLevelDetailed(preliminaryRiskState, currentZone, stableBias.label, whaleSignal.label);
  const breakdownBase = intelGetAttractivenessBreakdown(price, ma200w, preliminaryRiskLevel, currentZone, stableBias.label, whaleSignal.label);
  const zoneScore = Number(clamp(rawInvestorAttractiveness, 1.5, 8.8).toFixed(1));
  const participationShift = zoneScore - breakdownBase.total;
  const breakdown = { ...breakdownBase, participationScore: Number((breakdownBase.participationScore + participationShift).toFixed(1)), total: zoneScore };
  const rawRiskState = intelGetRiskState(
    currentZone,
    regime,
    whaleSignal.label,
    zoneScore,
    stableBias.label,
    flowPulse.label
  );
  const riskState = applyRiskStateConfirmation(rawRiskState);
  const priceExtensionRisk = intelGetPriceExtensionRisk(change24h, currentZone);
  const baseRawRiskLevel = intelGetRiskLevelDetailed(riskState, currentZone, stableBias.label, whaleSignal.label);
  const rawRiskLevel = intelApplyRiskLevelFloor(baseRawRiskLevel, priceExtensionRisk.riskFloor);
  const riskLevel = applyRiskLevelConfirmation(rawRiskLevel, riskState);
  const attractiveness = intelGetAttractivenessLabel(zoneScore);
  const shortTermRegime = intelGetShortTermRegime(change24h, buyPressure, sellPressure, whaleSignal.direction);
  const rawMediumTermRegime = intelGetMediumTermRegime(
    currentZone,
    whaleSignal.direction,
    zoneScore,
    stableBias.label,
    riskState,
    flowPulse.label,
    shortTermRegime
  );
  const mediumTermRegime = applyMediumTermRegimeConfirmation(rawMediumTermRegime);
  const longTermRegime = intelGetLongTermRegime(price, ma200w, currentZone);
  const rawEarlyRisk = intelGetEarlyRiskWarning(riskLevel, riskState, stableBias.label, whaleSignal.label, shortTermRegime, currentZone, priceExtensionRisk);
  const earlyRisk = applyEarlyRiskConfirmation(rawEarlyRisk, riskLevel);
  const linkToMarket = intelGetLinkToMarket(riskLevel, currentZone, stableBias.label, earlyRisk.label);
  const zoneExplanation = intelGetZoneExplanation(currentZone);
  const marketRegimeMeaning = intelGetMarketRegimeMeaning(regime, flowPulse.label, shortTermRegime);
  const investmentOutlookMeaning = intelGetInvestmentOutlookMeaning(stableBias, confidenceState, flowPulse);
  const riskOutlookMeaning = intelGetRiskOutlookMeaning({
    riskState,
    riskLevel,
    earlyRisk,
    currentZone,
    whaleSignal,
    shortTermRegime,
    priceExtensionRisk,
  });
  const structuralOutlookMeaning = intelGetStructuralOutlookMeaning({
    shortTermRegime,
    mediumTermRegime,
    longTermRegime,
    currentZone,
  });

  return {
    regime,
    flowPulse: {
      label: flowPulse.label,
    },
    stableBias: {
      label: stableBias.label,
      confidence: stableBias.confidence,
      state: stableBias.state,
      pendingLabel: stableBias.pendingLabel,
      pendingCount: stableBias.pendingCount,
    },
    confidenceState: {
      label: confidenceState.label,
    },
    whaleSignal,
    currentZone,
    riskState,
    riskLevel,
    breakdown,
    zoneScore,
    attractiveness,
    shortTermRegime,
    mediumTermRegime,
    longTermRegime,
    earlyRisk: {
      label: earlyRisk.label,
      strength: earlyRisk.strength,
    },
    linkToMarket,
    marketRegimeMeaning,
    investmentOutlookMeaning,
    riskOutlookMeaning,
    structuralOutlookMeaning,
  };
}

async function getIntelligencePayload() {
  const [tickerResult, tradesResult, weeklyResult] = await Promise.allSettled([
    fetchBinanceTicker24h(),
    fetchBinanceTrades(1000),
    fetchBinanceKlinesWeekly(260),
  ]);

const ticker = tickerResult.status === "fulfilled" ? tickerResult.value : null;
const tradesRaw = tradesResult.status === "fulfilled" ? tradesResult.value : null;
const weeklyRaw = weeklyResult.status === "fulfilled" ? weeklyResult.value : null;

const dataHealth = getDataHealth([
  {
    name: "ticker",
    status: ticker ? "live" : "missing",
  },
  {
    name: "trades",
    status: Array.isArray(tradesRaw) && tradesRaw.length >= 100 ? "live" : "missing",
  },
  {
    name: "weeklyKlines",
    status: Array.isArray(weeklyRaw) && weeklyRaw.length >= 200 ? "live" : "missing",
  },
]);

  const trades = Array.isArray(tradesRaw) ? tradesRaw : [];
  const weekly = Array.isArray(weeklyRaw) ? weeklyRaw : [];

  let buyPressure = 0;
  let sellPressure = 0;

  let largeBuyValue = 0;
  let largeSellValue = 0;

  let whaleBuyValue = 0;
  let whaleSellValue = 0;

  let institutionalBuyValue = 0;
  let institutionalSellValue = 0;

  trades.forEach((trade) => {
    const qty = number(trade?.qty);
    const price = number(trade?.price);
    const value = qty * price;

    if (trade?.isBuyerMaker) {
      sellPressure += qty;
    } else {
      buyPressure += qty;
    }

    if (value >= 30000) {
      if (trade?.isBuyerMaker) {
        largeSellValue += value;
      } else {
        largeBuyValue += value;
      }
    }

    if (value >= 100000) {
      if (trade?.isBuyerMaker) {
        whaleSellValue += value;
      } else {
        whaleBuyValue += value;
      }
    }

    if (value >= 500000) {
      if (trade?.isBuyerMaker) {
        institutionalSellValue += value;
      } else {
        institutionalBuyValue += value;
      }
    }
  });

  const highs = weekly
    .map((candle) => number(candle[2]))
    .filter((value) => Number.isFinite(value) && value > 0);

  const lows = weekly
    .map((candle) => number(candle[3]))
    .filter((value) => Number.isFinite(value) && value > 0);

  const closes = weekly
    .map((candle) => number(candle[4]))
    .filter((value) => Number.isFinite(value) && value > 0);

  const closes52 = closes.slice(-52);
  const sortedCloses52 = [...closes52].sort((a, b) => a - b);

  const yearlyHigh = maxOf(highs.slice(-52));
  const yearlyLow = minOf(lows.slice(-52));
  
  const last200Weeks = closes.slice(-200);
  const ma200w = average(last200Weeks);

  const p20 = getPercentile(sortedCloses52, 0.2);
  const p40 = getPercentile(sortedCloses52, 0.4);
  const p60 = getPercentile(sortedCloses52, 0.6);
  const p80 = getPercentile(sortedCloses52, 0.8);

  const yearlyRange = yearlyHigh - yearlyLow;

  let deepValueUpper = average([
    p20,
    ma200w * 0.95,
    yearlyLow + yearlyRange * 0.22,
  ]);

  let accumulationUpper = average([
    p40,
    ma200w * 1.08,
    yearlyLow + yearlyRange * 0.4,
  ]);

  let fairValueUpper = average([
    p60,
    ma200w * 1.35,
    yearlyLow + yearlyRange * 0.62,
  ]);

  let premiumUpper = average([
    p80,
    ma200w * 1.75,
    yearlyLow + yearlyRange * 0.84,
  ]);

  if (accumulationUpper <= deepValueUpper) {
    accumulationUpper = deepValueUpper * 1.08;
  }

  if (fairValueUpper <= accumulationUpper) {
    fairValueUpper = accumulationUpper * 1.12;
  }

  if (premiumUpper <= fairValueUpper) {
    premiumUpper = fairValueUpper * 1.14;
  }

  const price = number(ticker?.lastPrice);
  const change24h = number(ticker?.priceChangePercent);

  const flowScoreRaw = ratioScore(buyPressure, sellPressure);
  const whaleScoreRaw = ratioScore(whaleBuyValue, whaleSellValue);
  const institutionalScoreRaw = ratioScore(institutionalBuyValue, institutionalSellValue);

  const flowScore = clamp(flowScoreRaw, -100, 100);
  const whaleScore = clamp(whaleScoreRaw, -100, 100);
  const institutionalScore = clamp(institutionalScoreRaw, -100, 100);

  const combinedFlowScore = average([flowScore, whaleScore, institutionalScore]);

  const valuationZone = getValuationZone(price, {
    deepValueUpper,
    accumulationUpper,
    fairValueUpper,
    premiumUpper,
  });

  const intelligenceAntiFomoActive =
    (Number.isFinite(change24h) && change24h >= 3.2 && combinedFlowScore >= 12) ||
    (Number.isFinite(change24h) && change24h >= 2.4 && valuationZone !== "deep_value" && valuationZone !== "accumulation") ||
    (valuationZone === "premium" && Number.isFinite(change24h) && change24h > 1.6) ||
    valuationZone === "overheated";

  const rawInvestorAttractiveness = calculateInvestorAttractiveness({
    price,
    change24h,
    deepValueUpper,
    accumulationUpper,
    fairValueUpper,
    premiumUpper,
    flowScore,
    whaleScore,
    institutionalScore,
    antiFomoActive: intelligenceAntiFomoActive,
    ma200w,
  });

  const candidateBias = determineInvestorBiasCandidate({
    valuationZone,
    combinedFlowScore,
    previousBias: INTELLIGENCE_STATE.stableBias,
  });

  const now = Date.now();
  const stableBias = applyBiasConfirmation(candidateBias, now);
  const stableInvestorAttractiveness = updateStableInvestorAttractiveness(rawInvestorAttractiveness, now);
  const targetBiasConfidence = calculateBiasConfidenceTarget({
    stableBias,
    flowScore,
    whaleScore,
    institutionalScore,
    investorAttractiveness: stableInvestorAttractiveness,
    pendingBias: INTELLIGENCE_STATE.pendingBias,
  });
  const stableBiasConfidence = updateStableBiasConfidence(targetBiasConfidence, now);

  INTELLIGENCE_STATE.lastUpdatedAt = now;

  const intelligenceModel = buildIntelligenceModel({
    price,
    change24h,
    buyPressure,
    sellPressure,
    largeBuyValue,
    largeSellValue,
    whaleBuyValue,
    whaleSellValue,
    institutionalBuyValue,
    institutionalSellValue,
    yearlyHigh,
    yearlyLow,
    ma200w,
    deepValueUpper,
    accumulationUpper,
    fairValueUpper,
    premiumUpper,
    rawInvestorAttractiveness: stableInvestorAttractiveness,
    investorBias: stableBias,
    stableBiasConfidence,
    flowScore,
    whaleScore,
    institutionalScore,
    pendingBias: INTELLIGENCE_STATE.pendingBias,
    pendingBiasCount: INTELLIGENCE_STATE.pendingBiasCount,
  });

  return {
    price,
    change24h,
    dataHealth,
    intelligenceModel,
    yearlyHigh,
    yearlyLow,
    ma200w,
    deepValueUpper,
    accumulationUpper,
    fairValueUpper,
    premiumUpper,
  };
}

app.get("/", (_req, res) => {
  res.json({
    ok: true,
    name: "Revelix Backend",
    endpoints: [
      "/health",
      "/api/dashboard",
      "/api/market-data",
      "/api/order-flow",
      "/api/market-advanced",
      "/api/intelligence",
      "/api/billing/create-checkout-session",
      "/api/billing/create-portal-session",
      "/api/billing/preview-status",
      "/api/billing/start-preview",
      "/api/billing/pause-preview",
      "/api/billing/subscription-status",
      "/api/push/register",
      "/api/push/unregister",
    ],
  });
});

// Public bootstrap config. The mobile app calls this before authentication so
// old builds can be stopped before they load market data or user screens.
app.get("/api/app-config", (_req, res) => {
  res.set("Cache-Control", "no-store");
  res.json({
    minimumVersion: APP_MINIMUM_VERSION,
    latestVersion: APP_LATEST_VERSION,
    updateUrl: APP_UPDATE_URL,
    forceUpdate: true,
  });
});

async function getAuthenticatedSupabaseUser(req) {
  if (!supabase) return null;
  const header = req.get("authorization") || "";
  const token = header.startsWith("Bearer ") ? header.slice(7).trim() : "";
  if (!token) return null;
  const { data, error } = await supabase.auth.getUser(token);
  if (error || !data?.user) return null;
  return data.user;
}

// Creates the hosted Stripe Checkout page for the authenticated Revelix user.
// The card is collected now and the subscription starts after a 7-day trial.
app.post("/api/billing/create-checkout-session", async (req, res) => {
  try {
    if (!stripe) {
      return res.status(503).json({ ok: false, error: "Stripe is not configured" });
    }

    const user = await getAuthenticatedSupabaseUser(req);
    if (!user) {
      return res.status(401).json({ ok: false, error: "Authentication required" });
    }

    // Reuse a Stripe customer explicitly tied to this Supabase user. This
    // keeps subscription status lookups stable when Checkout returns.
    let customer = await findStripeCustomerForUser(user);
    if (!customer) {
      customer = await stripe.customers.create({
        email: user.email || undefined,
        metadata: { supabase_user_id: user.id },
      });
    } else if (customer.metadata?.supabase_user_id !== user.id) {
      customer = await stripe.customers.update(customer.id, {
        metadata: { ...customer.metadata, supabase_user_id: user.id },
      });
    }
    if (supabase && user.user_metadata?.stripe_customer_id !== customer.id) {
      const { error: metadataError } = await supabase.auth.admin.updateUserById(user.id, {
        user_metadata: { ...(user.user_metadata || {}), stripe_customer_id: customer.id },
      });
      if (metadataError) console.warn("Unable to save Stripe customer ID:", metadataError.message);
    }

    const existingSubscriptions = await stripe.subscriptions.list({
      customer: customer.id,
      status: "all",
      limit: 100,
    });
    const currentSubscription = existingSubscriptions.data.find((subscription) =>
      ["trialing", "active"].includes(subscription.status)
    );
    if (currentSubscription) {
      return res.status(409).json({
        ok: false,
        error: "A subscription is already active for this account",
      });
    }
    // Stripe sets trial_start only after a trial has actually started. An
    // incomplete Checkout subscription with null dates must not consume it.
    const trialAlreadyStarted = existingSubscriptions.data.some((subscription) =>
      subscription.trial_start != null &&
      ["trialing", "active", "past_due", "unpaid", "canceled"].includes(subscription.status)
    );

    const requestedOrigin = typeof req.body?.origin === "string" ? req.body.origin : "";
    const safeOrigin = /^https?:\/\//i.test(requestedOrigin)
      ? requestedOrigin.replace(/\/$/, "")
      : null;
    const successUrl = safeOrigin
      ? `${safeOrigin}/?checkout=success&session_id={CHECKOUT_SESSION_ID}`
      : STRIPE_SUCCESS_URL;
    const cancelUrl = safeOrigin ? `${safeOrigin}/?checkout=cancelled` : STRIPE_CANCEL_URL;

    const session = await stripe.checkout.sessions.create({
      mode: "subscription",
      ui_mode: "hosted",
      success_url: successUrl,
      cancel_url: cancelUrl,
      customer: customer.id,
      client_reference_id: user.id,
      line_items: [{ price: STRIPE_PRICE_ID, quantity: 1 }],
      payment_method_collection: "always",
      subscription_data: {
        ...(trialAlreadyStarted ? {} : { trial_period_days: 7 }),
        metadata: { supabase_user_id: user.id },
      },
      metadata: { supabase_user_id: user.id },
    });

    return res.json({ ok: true, sessionId: session.id, checkoutUrl: session.url });
  } catch (error) {
    console.error("Stripe checkout session error", error);
    return res.status(500).json({ ok: false, error: "Unable to create checkout session" });
  }
});

function getSafeOrigin(value) {
  return typeof value === "string" && /^https?:\/\//i.test(value)
    ? value.replace(/\/$/, "")
    : null;
}

async function findStripeCustomerForUser(user) {
  if (!stripe || !user?.id) return null;

  const preferredCustomerId = typeof user.user_metadata?.stripe_customer_id === "string"
    ? user.user_metadata.stripe_customer_id
    : null;
  if (preferredCustomerId) {
    try {
      const preferred = await stripe.customers.retrieve(preferredCustomerId);
      const ownerId = preferred?.metadata?.supabase_user_id;
      if (preferred && !preferred.deleted && (!ownerId || ownerId === user.id)) {
        return preferred;
      }
    } catch (error) {
      console.warn("Unable to load preferred Stripe customer:", error.message);
    }
  }

  // Search by the stable Supabase user ID before falling back to email.
  // Stripe customer search is indexed and avoids cross-account email matches.
  try {
    const matches = await stripe.customers.search({
      query: `metadata['supabase_user_id']:'${user.id}'`,
      limit: 10,
    });
    const matchedCustomer = matches.data.find((customer) => !customer.deleted);
    if (matchedCustomer) return matchedCustomer;
  } catch (error) {
    console.warn("Unable to search Stripe customer metadata:", error.message);
  }

  // Historical Checkout sessions carry the user ID even when the email on
  // the Stripe customer has since changed. Prefer this exact account match.
  try {
    const sessions = await stripe.checkout.sessions.list({ limit: 100 });
    const matched = sessions.data.find((checkoutSession) =>
      checkoutSession.client_reference_id === user.id && checkoutSession.customer
    );
    if (matched?.customer) {
      const customer = await stripe.customers.retrieve(matched.customer);
      if (customer && !customer.deleted) return customer;
    }
  } catch (error) {
    console.warn("Unable to match Stripe customer by checkout user ID:", error.message);
  }

  const customers = user.email
    ? await stripe.customers.list({ email: user.email, limit: 20 })
    : { data: [] };

  // Email alone is not an account identity. Only reuse an unclaimed legacy
  // customer when it has no subscription history; otherwise an old/deleted
  // Supabase account could make a genuinely new account inherit its trial.
  for (const customer of customers.data) {
    const customerOwnerId = customer.metadata?.supabase_user_id;
    if (customerOwnerId && customerOwnerId !== user.id) continue;

    const subscriptions = await stripe.subscriptions.list({
      customer: customer.id,
      status: "all",
      limit: 100,
    });

    const subscriptionOwners = subscriptions.data
      .map((subscription) => subscription.metadata?.supabase_user_id)
      .filter(Boolean);
    if (subscriptionOwners.some((ownerId) => ownerId !== user.id)) continue;

    const explicitlyOwnedByUser = customerOwnerId === user.id ||
      subscriptionOwners.includes(user.id);
    if (explicitlyOwnedByUser) {
      return customer;
    }

    // Do not infer ownership of any historical Stripe subscription from an
    // email match. An unclaimed customer with no subscriptions is safe to reuse.
    if (subscriptions.data.length === 0 && !customerOwnerId) return customer;
  }

  return null;
}

// Opens Stripe's hosted Customer Portal for a signed-in web user.
app.post("/api/billing/create-portal-session", async (req, res) => {
  try {
    if (!stripe) {
      return res.status(503).json({ ok: false, error: "Stripe is not configured" });
    }

    const user = await getAuthenticatedSupabaseUser(req);
    if (!user) {
      return res.status(401).json({ ok: false, error: "Authentication required" });
    }

    const customer = await findStripeCustomerForUser(user);
    if (!customer) {
      return res.status(404).json({ ok: false, error: "No Stripe customer found for this account" });
    }

    const origin = getSafeOrigin(req.body?.origin);
    const returnUrl = origin || STRIPE_SUCCESS_URL.replace(/\/\?[^?]*$/, "");
    const portal = await stripe.billingPortal.sessions.create({
      customer: customer.id,
      return_url: returnUrl,
    });

    return res.json({ ok: true, portalUrl: portal.url });
  } catch (error) {
    console.error("Stripe portal session error", error);
    return res.status(500).json({ ok: false, error: "Unable to create customer portal session" });
  }
});

async function getPreviewResponse(user) {
  const metadata = user?.user_metadata || {};
  const expiresAt = metadata.revelix_preview_expires_at || null;
  const expiresMs = expiresAt ? Date.parse(expiresAt) : NaN;
  const savedRemainingSeconds = Number(metadata.revelix_preview_remaining_seconds);
  const remainingSeconds = Number.isFinite(expiresMs)
    ? Math.max(0, Math.ceil((expiresMs - Date.now()) / 1000))
    : !expiresAt && Number.isFinite(savedRemainingSeconds)
      ? Math.max(0, Math.ceil(savedRemainingSeconds))
      : 0;
  return {
    active: Number.isFinite(expiresMs) && remainingSeconds > 0,
    // Supabase metadata may arrive as a boolean or as a string after an
    // older client/update path. Treat both forms as the same permanent state.
    used: metadata.revelix_preview_used === true ||
      String(metadata.revelix_preview_used).toLowerCase() === "true",
    expiresAt,
    remainingSeconds,
  };
}

app.get("/api/billing/preview-status", async (req, res) => {
  try {
    const user = await getAuthenticatedSupabaseUser(req);
    if (!user) return res.status(401).json({ ok: false, error: "Authentication required" });
    return res.json(await getPreviewResponse(user));
  } catch (error) {
    console.error("Preview status error", error);
    return res.status(500).json({ ok: false, error: "Unable to read preview status" });
  }
});

app.post("/api/billing/start-preview", async (req, res) => {
  try {
    if (!supabase) {
      return res.status(503).json({ ok: false, error: "Supabase is not configured" });
    }

    const user = await getAuthenticatedSupabaseUser(req);
    if (!user) return res.status(401).json({ ok: false, error: "Authentication required" });

    const current = await getPreviewResponse(user);
    if (current.active) return res.json(current);
    if (current.used && current.remainingSeconds <= 0) {
      return res.status(409).json({ ok: false, error: "Preview already used", ...current });
    }

    const startedAt = new Date();
    const remainingSeconds = current.used ? current.remainingSeconds : 10 * 60;
    const expiresAt = new Date(startedAt.getTime() + remainingSeconds * 1000);
    const metadata = {
      ...(user.user_metadata || {}),
      revelix_preview_used: true,
      revelix_preview_started_at: user.user_metadata?.revelix_preview_started_at || startedAt.toISOString(),
      revelix_preview_remaining_seconds: remainingSeconds,
      revelix_preview_expires_at: expiresAt.toISOString(),
    };

    const { data: updated, error } = await supabase.auth.admin.updateUserById(user.id, {
      user_metadata: metadata,
    });
    if (error || !updated?.user) throw error || new Error("Unable to save preview state");
    return res.json(await getPreviewResponse(updated.user));
  } catch (error) {
    console.error("Start preview error", error);
    return res.status(500).json({ ok: false, error: "Unable to start preview" });
  }
});

app.post("/api/billing/pause-preview", async (req, res) => {
  try {
    if (!supabase) {
      return res.status(503).json({ ok: false, error: "Supabase is not configured" });
    }

    const user = await getAuthenticatedSupabaseUser(req);
    if (!user) return res.status(401).json({ ok: false, error: "Authentication required" });

    const current = await getPreviewResponse(user);
    if (!current.active) return res.json(current);

    const metadata = {
      ...(user.user_metadata || {}),
      revelix_preview_used: true,
      revelix_preview_remaining_seconds: current.remainingSeconds,
      revelix_preview_expires_at: null,
    };
    const { data: updated, error } = await supabase.auth.admin.updateUserById(user.id, {
      user_metadata: metadata,
    });
    if (error || !updated?.user) throw error || new Error("Unable to pause preview");
    return res.json(await getPreviewResponse(updated.user));
  } catch (error) {
    console.error("Pause preview error", error);
    return res.status(500).json({ ok: false, error: "Unable to pause preview" });
  }
});

app.get("/api/billing/subscription-status", async (req, res) => {
  try {
    if (!stripe) return res.status(503).json({ ok: false, error: "Stripe is not configured" });
    const user = await getAuthenticatedSupabaseUser(req);
    if (!user) return res.status(401).json({ ok: false, error: "Authentication required" });
    const customer = await findStripeCustomerForUser(user);
    if (!customer) {
      return res.json({
        active: false,
        trialing: false,
        trialUsed: false,
        status: "none",
      });
    }
    const subscriptions = await stripe.subscriptions.list({
      customer: customer.id,
      status: "all",
      limit: 20,
    });
    const ordered = [...subscriptions.data].sort((a, b) =>
      Number(b.created || 0) - Number(a.created || 0)
    );
    // A stray incomplete Checkout must not hide another valid subscription.
    const current = ordered.find((subscription) =>
      ["trialing", "active"].includes(subscription.status)
    ) || ordered.find((subscription) =>
      ["past_due", "unpaid"].includes(subscription.status)
    ) || ordered.find((subscription) =>
      subscription.status === "incomplete"
    ) || ordered[0] || null;
    const trialing = current?.status === "trialing";
    // Only trialing/active grants access. Billing retry or unpaid must not
    // leave the user inside the paid app after the trial/payment fails.
    const active = trialing || current?.status === "active";
    const trialUsed = ordered.some((subscription) =>
      subscription.trial_start != null &&
      ["trialing", "active", "past_due", "unpaid", "canceled"].includes(subscription.status)
    );
    return res.json({
      active,
      trialing,
      trialUsed,
      status: current?.status || "none",
      trialEndsAt: current?.trial_end ? new Date(current.trial_end * 1000).toISOString() : null,
      currentPeriodEnd: current?.current_period_end ? new Date(current.current_period_end * 1000).toISOString() : null,
      cancelAtPeriodEnd: current?.cancel_at_period_end === true,
    });
  } catch (error) {
    console.error("Subscription status error", error);
    return res.status(500).json({ ok: false, error: "Unable to read subscription status" });
  }
});

app.post("/api/push/register", async (req, res) => {
  try {
    const { token } = req.body || {};

    if (!supabase) {
      return res.status(500).json({ ok: false, error: "Supabase is not configured" });
    }

    if (!token || !isExpoPushToken(token)) {
      return res.status(400).json({ ok: false, error: "Invalid push token" });
    }

    const { data: existing, error: selectError } = await supabase
      .from("push_tokens")
      .select("id")
      .eq("token", token)
      .maybeSingle();

    if (selectError) {
      console.error("Push register select error:", selectError);
      return res.status(500).json({ ok: false, error: "Failed to check existing token" });
    }

    if (existing?.id) {
      return res.json({ ok: true, existing: true });
    }

    const { error: insertError } = await supabase
      .from("push_tokens")
      .insert({
        token,
        created_at: new Date().toISOString(),
        last_sent_at: null,
        last_type: null,
      });

    if (insertError) {
      console.error("Push register insert error:", insertError);
      return res.status(500).json({ ok: false, error: "Failed to register push token" });
    }

    console.log("Push token registered:", token);
    res.json({ ok: true });
  } catch (error) {
    console.error("Push register failed:", error);
    res.status(500).json({ ok: false, error: "Unexpected register error" });
  }
});

app.post("/api/push/unregister", async (req, res) => {
  try {
    const { token } = req.body || {};

    if (!supabase) {
      return res.status(500).json({ ok: false, error: "Supabase is not configured" });
    }

    if (!token) {
      return res.status(400).json({ ok: false, error: "Token is required" });
    }

    const { error } = await supabase
      .from("push_tokens")
      .delete()
      .eq("token", token);

    if (error) {
      console.error("Push unregister error:", error);
      return res.status(500).json({ ok: false, error: "Failed to unregister token" });
    }

    console.log("Push token removed:", token);
    res.json({ ok: true });
  } catch (error) {
    console.error("Push unregister failed:", error);
    res.status(500).json({ ok: false, error: "Unexpected unregister error" });
  }
});

app.get("/api/dashboard", async (_req, res) => {
  const startedAt = Date.now();
  try {
    const result = await withStaleWhileRevalidate(
      "dashboard",
      DASHBOARD_TTL,
      getDashboardPayload,
      { allowStaleOnError: true, staleWaitMs: 5000 }
    );
    logEndpointTiming("dashboard", startedAt, result.cacheStatus);
    res.json(withUnifiedDisplayPrice(result.value));
  } catch (error) {
    logEndpointTiming("dashboard", startedAt, "error");
    console.error("Dashboard endpoint failed:", error);
    res.status(500).json({ ok: false, error: "Failed to load dashboard data" });
  }
});

app.get("/api/market-data", async (_req, res) => {
  const startedAt = Date.now();
  try {
    const result = await withStaleWhileRevalidate(
      "market-data",
      MARKET_DATA_TTL,
      getMarketDataPayload,
      { allowStaleOnError: true, staleWaitMs: 5000 }
    );
    logEndpointTiming("market-data", startedAt, result.cacheStatus);
    res.json(withUnifiedDisplayPrice(result.value));
  } catch (error) {
    logEndpointTiming("market-data", startedAt, "error");
    console.error("Market data endpoint failed:", error);
    res.status(500).json({ ok: false, error: "Failed to load market data" });
  }
});

app.get("/api/order-flow", async (_req, res) => {
  const startedAt = Date.now();
  try {
    const result = await withStaleWhileRevalidate(
      "order-flow",
      ORDER_FLOW_TTL,
      getOrderFlowPayload,
      { allowStaleOnError: true }
    );
    logEndpointTiming("order-flow", startedAt, result.cacheStatus);
    res.json(withUnifiedDisplayPrice(result.value));
  } catch (error) {
    logEndpointTiming("order-flow", startedAt, "error");
    console.error("Order flow endpoint failed:", error);
    res.status(500).json({ ok: false, error: "Failed to load order flow data" });
  }
});

app.get("/api/market-advanced", async (_req, res) => {
  const startedAt = Date.now();
  try {
    const result = await withStaleWhileRevalidate(
      "market-advanced",
      MARKET_ADVANCED_TTL,
      getMarketAdvancedPayload,
      { allowStaleOnError: true }
    );
    logEndpointTiming("market-advanced", startedAt, result.cacheStatus);
    res.json(withUnifiedDisplayPrice(result.value));
  } catch (error) {
    logEndpointTiming("market-advanced", startedAt, "error");
    console.error("Market advanced endpoint failed:", error);
    res.status(500).json({ ok: false, error: "Failed to load market advanced data" });
  }
});

app.get("/api/intelligence", async (_req, res) => {
  const startedAt = Date.now();
  try {
    const result = await withStaleWhileRevalidate(
      "intelligence",
      INTELLIGENCE_TTL,
      getIntelligencePayload,
      { allowStaleOnError: true }
    );
    logEndpointTiming("intelligence", startedAt, result.cacheStatus);
    res.json(withUnifiedDisplayPrice(result.value));
  } catch (error) {
    logEndpointTiming("intelligence", startedAt, "error");
    console.error("Intelligence endpoint failed:", error);
    res.status(500).json({ ok: false, error: "Failed to load intelligence data" });
  }
});

app.get("/api/debug/binance", async (_req, res) => {
  const startedAt = Date.now();
  const cooldownRemainingMs = getBinanceCooldownRemainingMs();

  if (cooldownRemainingMs > 0) {
    return res.json({
      ok: false,
      skippedLiveProbe: true,
      reason: "binance_cooldown",
      baseUrl: BINANCE_MARKET_BASE_URL,
      cooldownRemainingSec: Math.ceil(cooldownRemainingMs / 1000),
      cooldownUntil: new Date(BINANCE_RATE_STATE.cooldownUntil).toISOString(),
      lastStatus: BINANCE_RATE_STATE.lastStatus,
      lastRetryAfterSec: BINANCE_RATE_STATE.lastRetryAfterSec,
      lastUsedWeight1m: BINANCE_RATE_STATE.lastUsedWeight1m,
      staleCacheLastPrice: getCache("binance_ticker_24h", true)?.lastPrice ?? null,
      lastGoodLastPrice: LAST_GOOD_TICKER?.lastPrice ?? null,
      checkedAt: new Date().toISOString(),
    });
  }

  try {
    const parsed = await fetchJson(
      `${BINANCE_MARKET_BASE_URL}/api/v3/ticker/24hr?symbol=BTCUSDT`,
      7000
    );

    res.json({
      ok: true,
      status: 200,
      durationMs: Date.now() - startedAt,
      baseUrl: BINANCE_MARKET_BASE_URL,
      validTicker: isValidTicker(parsed),
      liveLastPrice: parsed?.lastPrice ?? null,
      lastUsedWeight1m: BINANCE_RATE_STATE.lastUsedWeight1m,
      cooldownRemainingSec: Math.ceil(getBinanceCooldownRemainingMs() / 1000),
      staleCacheLastPrice: getCache("binance_ticker_24h", true)?.lastPrice ?? null,
      lastGoodLastPrice: LAST_GOOD_TICKER?.lastPrice ?? null,
      checkedAt: new Date().toISOString(),
    });
  } catch (error) {
    return res.json({
      ok: false,
      status: error?.status ?? null,
      error: error.message,
      durationMs: Date.now() - startedAt,
      baseUrl: BINANCE_MARKET_BASE_URL,
      cooldownRemainingSec: Math.ceil(getBinanceCooldownRemainingMs() / 1000),
      cooldownUntil: BINANCE_RATE_STATE.cooldownUntil
        ? new Date(BINANCE_RATE_STATE.cooldownUntil).toISOString()
        : null,
      lastRetryAfterSec: BINANCE_RATE_STATE.lastRetryAfterSec,
      lastUsedWeight1m: BINANCE_RATE_STATE.lastUsedWeight1m,
      staleCacheLastPrice: getCache("binance_ticker_24h", true)?.lastPrice ?? null,
      lastGoodLastPrice: LAST_GOOD_TICKER?.lastPrice ?? null,
      checkedAt: new Date().toISOString(),
    });
  }
});

async function getHealthPayload() {
  const now = Date.now();
  const cacheKeys = [
    "dashboard",
    "market-data",
    "order-flow",
    "market-advanced",
    "intelligence",
    "binance_ticker_24h",
    "coingecko_global",
    "fear_greed",
  ];

  const cache = {};
  cacheKeys.forEach((key) => {
    const entry = CACHE.get(key);
    cache[key] = entry
      ? {
          present: true,
          stale: now > entry.expiresAt,
          expiresInMs: Math.max(0, entry.expiresAt - now),
        }
      : { present: false, stale: true, expiresInMs: null };
  });

  return {
    ok: true,
    checkedAt: new Date().toISOString(),
    cache,
    inflight: Array.from(INFLIGHT.keys()),
    lastGoodTicker: LAST_GOOD_TICKER
      ? {
          lastPrice: LAST_GOOD_TICKER.lastPrice ?? null,
          priceChangePercent: LAST_GOOD_TICKER.priceChangePercent ?? null,
        }
      : null,
    binanceRateState: {
      baseUrl: BINANCE_MARKET_BASE_URL,
      cooldownActive: getBinanceCooldownRemainingMs(now) > 0,
      cooldownRemainingSec: Math.ceil(getBinanceCooldownRemainingMs(now) / 1000),
      cooldownUntil: BINANCE_RATE_STATE.cooldownUntil
        ? new Date(BINANCE_RATE_STATE.cooldownUntil).toISOString()
        : null,
      lastStatus: BINANCE_RATE_STATE.lastStatus,
      lastRetryAfterSec: BINANCE_RATE_STATE.lastRetryAfterSec,
      lastUsedWeight1m: BINANCE_RATE_STATE.lastUsedWeight1m,
      lastRateEventAt: BINANCE_RATE_STATE.lastRateEventAt
        ? new Date(BINANCE_RATE_STATE.lastRateEventAt).toISOString()
        : null,
      lastSuccessfulAt: BINANCE_RATE_STATE.lastSuccessfulAt
        ? new Date(BINANCE_RATE_STATE.lastSuccessfulAt).toISOString()
        : null,
    },
    intelligenceState: {
      stableBias: INTELLIGENCE_STATE.stableBias,
      stableBiasConfidence: INTELLIGENCE_STATE.stableBiasConfidence,
      stableAttractiveness: INTELLIGENCE_STATE.stableAttractiveness,
      pendingBias: INTELLIGENCE_STATE.pendingBias,
      pendingBiasCount: INTELLIGENCE_STATE.pendingBiasCount,
      bootstrapped: INTELLIGENCE_STATE.bootstrapped,
      lastBiasEvaluationAt: INTELLIGENCE_STATE.lastBiasEvaluationAt
        ? new Date(INTELLIGENCE_STATE.lastBiasEvaluationAt).toISOString()
        : null,
      lastBiasCommitAt: INTELLIGENCE_STATE.lastBiasCommitAt
        ? new Date(INTELLIGENCE_STATE.lastBiasCommitAt).toISOString()
        : null,
    },
  };
}


app.get("/api/health", async (_req, res) => {
  res.json(await getHealthPayload());
});

async function warmCoreSnapshots() {
  const startedAt = Date.now();
  try {
    await Promise.allSettled([
      refreshCacheInBackground("dashboard", DASHBOARD_TTL, getDashboardPayload, { allowStaleOnError: true }),
      refreshCacheInBackground("market-data", MARKET_DATA_TTL, getMarketDataPayload, { allowStaleOnError: true }),
      refreshCacheInBackground("order-flow", ORDER_FLOW_TTL, getOrderFlowPayload, { allowStaleOnError: true }),
      refreshCacheInBackground("market-advanced", MARKET_ADVANCED_TTL, getMarketAdvancedPayload, { allowStaleOnError: true }),
      refreshCacheInBackground("intelligence", INTELLIGENCE_TTL, getIntelligencePayload, { allowStaleOnError: true }),
    ]);
    console.log(`[PERF] warmCoreSnapshots ${Date.now() - startedAt}ms`);
  } catch (error) {
    console.warn("Snapshot warmup failed:", error.message);
  }
}

app.listen(PORT, () => {
  console.log(`Revelix backend is running on port ${PORT}`);

  warmCoreSnapshots();

  // Keep snapshots warm, but avoid hammering upstream APIs every 30 seconds.
  // User requests still trigger an immediate background refresh whenever a
  // snapshot has expired, while receiving the last valid data instantly.
  setInterval(() => {
    warmCoreSnapshots();
  }, 60 * 1000);

  setTimeout(() => {
    processPushSignals();
  }, 30 * 1000);

  setInterval(() => {
    processPushSignals();
  }, 15 * 60 * 1000);
});
