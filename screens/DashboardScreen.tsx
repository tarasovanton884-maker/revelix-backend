import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  RefreshControl,
  ScrollView,
  StyleSheet,
  Text,
  View,
  useWindowDimensions,
} from "react-native";
import { SafeAreaView } from "react-native-safe-area-context";
import PremiumGate from "./PremiumGate";

const BACKEND_URL = "https://revelix-backend.onrender.com";

type BinanceKline = [
  number,
  string,
  string,
  string,
  string,
  string,
  number,
  string,
  number,
  string,
  string,
  string
];

type FearGreedData = {
  value: number;
  classification: string;
};

type DominanceData = {
  btcDominance: number;
  marketCapChange24h: number;
};

type DashboardData = {
  price: number;
  change24h: number;
  high24h: number;
  low24h: number;
  quoteVolume24h: number;
  bidPrice: number;
  askPrice: number;
  high30d: number;
  low30d: number;
  high90d: number;
  low90d: number;
  close7d: number;
  perf30d: number;
  perf90d: number;
  volRatio: number;
  fearGreed: FearGreedData | null;
  dominance: DominanceData | null;
};

type MarketStructure = {
  trend: string;
  volatility: string;
  liquidity: string;
};

type PositioningBlock = {
  title: string;
  stance: string;
  intro: string;
  action: string;
  rationale: string;
};

type SignalResult = {
  signal: string;
  confidence: number;
  conviction: string;
  entryRisk: string;
  summary: string;
  meaning: string;
  tone: string;
  detail: string;
  why1: string;
  why2: string;
  why3: string;
  cyclePosition: string;
  marketState: string;
  holderBehavior: string;
  positioning: PositioningBlock;
  marketStructure: MarketStructure;
  antiFomoActive: boolean;
};

type SignalState = {
  displayedScore: number;
  displayedSignal: string;
};

function clamp(value: number, min: number, max: number): number {
  return Math.max(min, Math.min(max, value));
}

function minOf(values: number[]): number {
  const valid = values.filter((value) => Number.isFinite(value) && value > 0);
  if (!valid.length) return 0;
  return Math.min(...valid);
}

function maxOf(values: number[]): number {
  const valid = values.filter((value) => Number.isFinite(value) && value > 0);
  if (!valid.length) return 0;
  return Math.max(...valid);
}

function avgOf(values: number[]): number {
  const valid = values.filter((value) => Number.isFinite(value));
  if (!valid.length) return 0;
  return valid.reduce((sum, value) => sum + value, 0) / valid.length;
}

function percentChange(current: number, previous: number): number {
  if (!Number.isFinite(current) || !Number.isFinite(previous) || previous <= 0) {
    return 0;
  }
  return ((current - previous) / previous) * 100;
}

function getCloseAtOffset(closes: number[], offsetFromEnd: number): number {
  if (closes.length <= offsetFromEnd) return 0;
  return closes[closes.length - 1 - offsetFromEnd];
}

function formatMoney(value: number): string {
  if (!Number.isFinite(value)) return "$0";
  return `$${Math.round(value).toLocaleString("en-US")}`;
}

function formatBigMoney(value: number): string {
  if (!Number.isFinite(value)) return "$0";
  return new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "USD",
    notation: "compact",
    maximumFractionDigits: 2,
  }).format(value);
}

function formatPercent(value: number): string {
  if (!Number.isFinite(value)) return "0.00%";
  return `${value >= 0 ? "+" : ""}${value.toFixed(2)}%`;
}

function getPillColor(label: string): string {
  const green = [
    "Strong Buy",
    "Buy",
    "Constructive",
    "Low",
    "Recovery",
    "Accumulation",
    "Supportive",
    "Bullish",
    "Attractive",
    "Early Cycle",
    "Undervalued",
    "Accumulating",
    "Light accumulation",
    "Strong",
  ];

  const red = [
    "Risk-Off",
    "High",
    "Bearish",
    "Fragile",
    "Overheated",
    "Peak Risk",
    "Distributing",
    "Wait for lower entries",
    "Weak",
  ];

  if (green.includes(label)) return "#00d09c";
  if (red.includes(label)) return "#ff5c5c";
  return "#f5b942";
}

function getFearGreedColor(value: number, classification: string): string {
  if (classification === "Extreme Fear" || classification === "Fear") return "#00d09c";
  if (classification === "Extreme Greed" || classification === "Greed") return "#ff5c5c";
  if (value <= 45) return "#00d09c";
  if (value >= 55) return "#ff5c5c";
  return "#f5b942";
}

function getVolumeRegime(volRatio: number): { label: string; note: string } {
  if (volRatio >= 1.15) {
    return {
      label: "Strong",
      note: "Participation is above average and supports the current move better.",
    };
  }

  if (volRatio <= 0.85) {
    return {
      label: "Weak",
      note: "Participation is below average, so the move has less support behind it.",
    };
  }

  return {
    label: "Neutral",
    note: "Participation is close to average and does not strongly confirm or weaken the move.",
  };
}

async function getDashboardData(
  previousFearGreed: FearGreedData | null,
  previousDominance: DominanceData | null,
  shouldRefreshFearGreed: boolean,
  shouldRefreshDominance: boolean
): Promise<DashboardData> {
  const response = await fetch(`${BACKEND_URL}/api/market-data`);

  if (!response.ok) {
    throw new Error("Backend market-data request failed");
  }

  const backend = await response.json();

  const fearGreed: FearGreedData | null =
    shouldRefreshFearGreed || !previousFearGreed
      ? {
          value: Number(backend?.fearGreed?.value ?? 0),
          classification: String(backend?.fearGreed?.classification ?? "Neutral"),
        }
      : previousFearGreed;

  const dominance: DominanceData | null =
    shouldRefreshDominance || !previousDominance
      ? {
          btcDominance: Number(backend?.dominanceBtcPct ?? 0),
          marketCapChange24h: Number(backend?.marketCapChange24h ?? 0),
        }
      : previousDominance;

  const perf7d = Number(backend?.perf7d ?? 0);
  const close7d =
    perf7d === -100
      ? Number(backend?.price ?? 0)
      : Number(backend?.price ?? 0) / (1 + perf7d / 100);

  return {
    price: Number(backend?.price ?? 0),
    change24h: Number(backend?.change24hPct ?? 0),
    high24h: Number(backend?.high24h ?? 0),
    low24h: Number(backend?.low24h ?? 0),
    quoteVolume24h: Number(backend?.volume24hUsd ?? 0),
    bidPrice: Number(backend?.bidPrice ?? 0),
    askPrice: Number(backend?.askPrice ?? 0),
    high30d: Number(backend?.high30d ?? 0),
    low30d: Number(backend?.low30d ?? 0),
    high90d: Number(backend?.high90d ?? 0),
    low90d: Number(backend?.low90d ?? 0),
    close7d,
    perf30d: Number(backend?.perf30d ?? 0),
    perf90d: Number(backend?.perf90d ?? 0),
    volRatio: Number(backend?.volRatio ?? 1),
    fearGreed,
    dominance,
  };
}

function getMarketStructure(data: DashboardData): MarketStructure {
  const perf7d = percentChange(data.price, data.close7d);
  const pos30 = clamp(((data.price - data.low30d) / Math.max(1, data.high30d - data.low30d)) * 100, 0, 100);

  let trend = "Range";
  if (data.perf90d > 8 && data.perf30d > 0) trend = "Bullish";
  if (data.perf90d < -6 || data.perf30d < -4) trend = "Bearish";

  let volatility = "Moderate";
  if (Math.abs(data.change24h) >= 3.5 || Math.abs(perf7d) >= 8) volatility = "High";
  if (Math.abs(data.change24h) <= 1.1 && Math.abs(perf7d) <= 3.5) volatility = "Low";

  let liquidity = "Neutral";
  if (data.volRatio >= 1.15 && pos30 < 82) liquidity = "Strong";
  if (data.volRatio <= 0.82 || pos30 > 86) liquidity = "Thin";

  return { trend, volatility, liquidity };
}

function scoreToSignal(score: number): string {
  if (score >= 90) return "Strong Buy";
  if (score >= 78) return "Buy";
  if (score >= 58) return "Constructive";
  if (score >= 42) return "Caution";
  return "Risk-Off";
}

function getConviction(signal: string, confidence: number): string {
  if (signal === "Strong Buy" || confidence >= 85) return "High";
  if (signal === "Buy" || signal === "Constructive" || confidence >= 68) return "Medium";
  return "Low";
}

function buildSignalResult(data: DashboardData, displayedScore: number): SignalResult {
  const structure = getMarketStructure(data);
  const fearGreedValue = data.fearGreed?.value ?? 50;
  const pos30 = clamp(((data.price - data.low30d) / Math.max(1, data.high30d - data.low30d)) * 100, 0, 100);
  const pos90 = clamp(((data.price - data.low90d) / Math.max(1, data.high90d - data.low90d)) * 100, 0, 100);

  const cyclePosition =
    pos90 < 32 && data.perf90d <= 4
      ? "Early Cycle"
      : pos90 < 62
        ? "Mid Cycle"
        : pos90 < 82
          ? "Late Cycle"
          : "Peak Risk";

  const marketState =
    pos30 <= 28 && fearGreedValue <= 42
      ? "Undervalued"
      : pos30 >= 74 || fearGreedValue >= 72
        ? "Overheated"
        : "Fair Value";

  const holderBehavior =
    (data.perf30d > 0 && data.change24h <= 0) || (pos90 < 55 && fearGreedValue <= 40)
      ? "Accumulating"
      : (data.perf30d < 0 && data.change24h < 0) || (pos90 > 72 && fearGreedValue >= 68)
        ? "Distributing"
        : "Neutral";

  const antiFomoActive =
    pos30 > 82 ||
    pos90 > 84 ||
    fearGreedValue >= 72 ||
    (data.change24h > 4 && structure.volatility === "High");

  let confidence = 52;
  const alignmentCount = [
    structure.trend === "Bullish",
    structure.liquidity === "Strong",
    marketState === "Undervalued",
    holderBehavior === "Accumulating",
    !antiFomoActive,
  ].filter(Boolean).length;

  confidence += alignmentCount * 6;
  confidence += clamp(Math.abs(displayedScore - 50) * 0.45, 0, 14);
  if (antiFomoActive) confidence -= 8;
  if (structure.liquidity === "Thin") confidence -= 6;
  confidence = clamp(confidence, 48, 95);

  let signal = scoreToSignal(displayedScore);

  if (signal === "Strong Buy" && (antiFomoActive || structure.liquidity !== "Strong")) {
    signal = "Buy";
  }
  if (signal === "Buy" && (antiFomoActive || structure.trend !== "Bullish")) {
    signal = displayedScore >= 58 ? "Constructive" : "Caution";
  }
  if ((signal === "Constructive" || signal === "Caution") && (structure.trend === "Bearish" || marketState === "Overheated")) {
    signal = displayedScore >= 42 ? "Caution" : "Risk-Off";
  }

  const conviction = getConviction(signal, confidence);

  let entryRisk = "Medium";
  if (marketState === "Undervalued" && holderBehavior === "Accumulating" && !antiFomoActive) {
    entryRisk = "Low";
  }
  if (marketState === "Overheated" || structure.trend === "Bearish" || antiFomoActive) {
    entryRisk = "High";
  }

  let summary =
    "Bitcoin is in a balanced regime. Conditions do not justify aggressive action, so this dashboard leans toward patience rather than forced conviction.";

  if (signal === "Strong Buy") {
    summary =
      "This is a rare high-confluence window. Structure, valuation and behavior are aligned strongly enough to support an exceptional accumulation setup.";
  } else if (signal === "Buy") {
    summary =
      "The setup is constructive enough for a buy bias, but only because structure, valuation and behavior are aligned. This state is intentionally strict.";
  } else if (signal === "Constructive") {
    summary =
      "The backdrop is improving, but it is not fully asymmetric yet. This favors selective entries and monitoring, not blind aggression.";
  } else if (signal === "Caution") {
    summary =
      "The market is not broken, but the setup is not clean enough for investors to treat it as a buy zone.";
  } else if (signal === "Risk-Off") {
    summary =
      "The current environment is too fragile for constructive positioning. Defensive risk management is more appropriate than trying to force a bullish interpretation here.";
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

  const why1 = `Cycle reads as ${cyclePosition}, market state is ${marketState.toLowerCase()}, and holder behavior is ${holderBehavior.toLowerCase()}.`;
  const why2 = antiFomoActive
    ? "The move already looks extended or sentiment is too hot, so the model is intentionally holding back."
    : "The move is not currently being blocked by the anti-FOMO filter.";
  const why3 = `Confidence is ${Math.round(confidence)}% and conviction is ${conviction.toLowerCase()}, which shows whether the setup is merely interesting or truly strong.`;

  let positioning: PositioningBlock = {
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
    conviction,
    entryRisk,
    summary,
    meaning,
    tone: summary,
    detail,
    why1,
    why2,
    why3,
    cyclePosition,
    marketState,
    holderBehavior,
    positioning,
    marketStructure: structure,
    antiFomoActive,
  };
}

export default function DashboardScreen() {
  const { width } = useWindowDimensions();
  // PREMIUM ACCESS TOGGLE: change false -> true for local premium testing
  const hasPremiumAccess = true;
  const isCompact = width < 390;
  const [data, setData] = useState<DashboardData | null>(null);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState("");
  const [lastUpdated, setLastUpdated] = useState<Date | null>(null);
  const [liveOn, setLiveOn] = useState(true);
  const [lastDominance, setLastDominance] = useState<DominanceData | null>(null);
  const [lastFearGreed, setLastFearGreed] = useState<FearGreedData | null>(null);
  const lastDominanceFetchRef = useRef<number>(0);
  const lastFearGreedFetchRef = useRef<number>(0);

  const signalStateRef = useRef<SignalState>({
    displayedScore: 58,
    displayedSignal: "Constructive",
  });
  const [signalState, setSignalState] = useState<SignalState>(signalStateRef.current);

  const computeScore = useCallback((result: DashboardData): number => {
    const structure = getMarketStructure(result);
    const fearGreedValue = result.fearGreed?.value ?? 50;
    const pos30 = clamp(((result.price - result.low30d) / Math.max(1, result.high30d - result.low30d)) * 100, 0, 100);
    const pos90 = clamp(((result.price - result.low90d) / Math.max(1, result.high90d - result.low90d)) * 100, 0, 100);

    let score = 50;

    if (structure.trend === "Bullish") score += 14;
    if (structure.trend === "Bearish") score -= 14;

    if (structure.liquidity === "Strong") score += 10;
    if (structure.liquidity === "Thin") score -= 10;

    if (fearGreedValue <= 30 && pos90 < 58) score += 10;
    if (fearGreedValue >= 72 || pos30 > 82) score -= 12;

    if (pos90 < 35) score += 8;
    if (pos90 > 84) score -= 10;

    if (result.perf30d > 0 && result.change24h <= 0) score += 5;
    if (result.perf30d < 0 && result.change24h < 0) score -= 6;

    if (result.volRatio >= 1.2) score += 4;
    if (result.volRatio <= 0.82) score -= 4;

    return clamp(score, 10, 98);
  }, []);

  const stabilizeSignal = useCallback((rawScore: number) => {
    const nextState = {
      displayedScore: clamp(rawScore, 0, 100),
      displayedSignal: scoreToSignal(rawScore),
    };
    signalStateRef.current = nextState;
    setSignalState(nextState);
  }, []);

  const loadData = useCallback(async (): Promise<void> => {
    try {
      setError("");

      const now = Date.now();
      const shouldRefreshFearGreed =
        !lastFearGreed || now - lastFearGreedFetchRef.current >= 5 * 60 * 1000;
      const shouldRefreshDominance =
        !lastDominance || now - lastDominanceFetchRef.current >= 10 * 60 * 1000;

      const result = await getDashboardData(
        lastFearGreed,
        lastDominance,
        shouldRefreshFearGreed,
        shouldRefreshDominance
      );

      if (result.fearGreed) {
        setLastFearGreed(result.fearGreed);
        if (shouldRefreshFearGreed) {
          lastFearGreedFetchRef.current = now;
        }
      }

      if (result.dominance) {
        setLastDominance(result.dominance);
        if (shouldRefreshDominance) {
          lastDominanceFetchRef.current = now;
        }
      }

      const rawScore = computeScore(result);
      setData(result);
      stabilizeSignal(rawScore);
      setLastUpdated(new Date());
    } catch (err) {
      console.log("Dashboard screen error:", err);
      setError("Failed to load live dashboard data");
    } finally {
      setLoading(false);
      setRefreshing(false);
    }
  }, [computeScore, lastDominance, lastFearGreed, stabilizeSignal]);

  useEffect(() => {
    loadData();
    const interval = setInterval(() => {
      loadData();
    }, 15000);
    return () => clearInterval(interval);
  }, [loadData]);

  useEffect(() => {
    const blink = setInterval(() => {
      setLiveOn((prev) => !prev);
    }, 700);
    return () => clearInterval(blink);
  }, []);

  const onRefresh = async (): Promise<void> => {
    setRefreshing(true);
    await loadData();
  };

  const signal = useMemo(() => {
    if (!data) return null;
    return buildSignalResult(data, signalState.displayedScore);
  }, [data, signalState.displayedScore]);

  if (loading && !data) {
    return (
      <SafeAreaView style={styles.safeArea} edges={["top", "left", "right", "bottom"]}>
        <View style={styles.loadingWrap}>
          <Text style={styles.loadingTitle}>Revelix</Text>
          <Text style={styles.loadingText}>Loading dashboard...</Text>
        </View>
      </SafeAreaView>
    );
  }

  if (error && !data) {
    return (
      <SafeAreaView style={styles.safeArea} edges={["top", "left", "right", "bottom"]}>
        <View style={styles.loadingWrap}>
          <Text style={styles.loadingTitle}>Revelix</Text>
          <Text style={[styles.loadingText, { color: "#ff5c5c" }]}>{error}</Text>
        </View>
      </SafeAreaView>
    );
  }

  const price = data?.price ?? 0;
  const change24h = data?.change24h ?? 0;
  const priceColor = change24h >= 0 ? "#00d09c" : "#ff5c5c";
  const rowStyle = isCompact ? styles.compactRowStack : styles.row;

  const fearGreedValue = data?.fearGreed?.value ?? 0;
  const fearGreedLabel = data?.fearGreed?.classification ?? "Unavailable";
  const fearGreedColor = getFearGreedColor(fearGreedValue, fearGreedLabel);
  const btcDom = data?.dominance?.btcDominance ?? 0;
  const domChange = data?.dominance?.marketCapChange24h ?? 0;
  const volumeRegime = getVolumeRegime(data?.volRatio ?? 1);

  return (
    <SafeAreaView style={styles.safeArea} edges={["top", "left", "right", "bottom"]}>
      <ScrollView
        style={styles.container}
        contentContainerStyle={[styles.content, isCompact && styles.contentCompact]}
        refreshControl={
          <RefreshControl refreshing={refreshing} onRefresh={onRefresh} tintColor="#ffffff" />
        }
      >
        <View style={styles.headerRow}>
          <View style={styles.headerLeft}>
            <Text style={[styles.brand, isCompact && styles.brandCompact]}>Revelix</Text>
            <Text style={[styles.screenTitle, isCompact && styles.screenTitleCompact]}>Dashboard</Text>
            <Text style={[styles.headerSub, isCompact && styles.headerSubCompact]}>Live BTC Overview</Text>
          </View>

          <View style={[styles.liveWrap, isCompact && styles.liveWrapCompact]}>
            <View style={[styles.liveDot, { backgroundColor: liveOn ? "#ff5c5c" : "#00d09c" }]} />
            <Text style={styles.liveText}>LIVE</Text>
          </View>
        </View>

        {error ? (
          <View style={styles.card}>
            <Text style={[styles.insightText, { color: "#ff5c5c" }]}>{error}</Text>
          </View>
        ) : null}

        <View style={styles.heroCard}>
          <View style={styles.heroTopRow}>
            <Text style={styles.heroLabel}>Dashboard Market Snapshot</Text>
            <View
              style={[
                styles.changeBadge,
                {
                  backgroundColor:
                    change24h >= 0 ? "rgba(0,208,156,0.14)" : "rgba(255,92,92,0.14)",
                },
              ]}
            >
              <Text style={[styles.changeBadgeText, { color: priceColor }]}>
                {formatPercent(change24h)}
              </Text>
            </View>
          </View>

          <Text style={[styles.heroPrice, isCompact && styles.heroPriceCompact, { color: priceColor }]}>
            {formatMoney(price)}
          </Text>

          <Text style={styles.heroHint}>
            Updated{" "}
            {lastUpdated
              ? lastUpdated.toLocaleTimeString([], {
                  hour: "2-digit",
                  minute: "2-digit",
                  second: "2-digit",
                })
              : "--:--:--"}
          </Text>
        </View>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Final Investor Signal</Text>

          <View style={styles.signalTopRow}>
            <View
              style={[
                styles.signalPill,
                { backgroundColor: `${getPillColor(signal?.signal ?? "Constructive")}22` },
              ]}
            >
              <Text
                style={[
                  styles.signalPillText,
                  { color: getPillColor(signal?.signal ?? "Constructive") },
                ]}
              >
                {signal?.signal ?? "Constructive"}
              </Text>
            </View>

            <Text style={[styles.confidenceText, isCompact && styles.confidenceTextCompact]}>
              Confidence: {Math.round(signal?.confidence ?? 0)}%
            </Text>
          </View>

          <View style={styles.metaPillRow}>
            <View
              style={[
                styles.convictionPill,
                { backgroundColor: `${getPillColor(signal?.conviction ?? "Medium")}22` },
              ]}
            >
              <Text
                style={[
                  styles.convictionText,
                  { color: getPillColor(signal?.conviction ?? "Medium") },
                ]}
              >
                Conviction: {signal?.conviction ?? "Medium"}
              </Text>
            </View>
          </View>

          <Text style={styles.helpTextMini}>{signal?.meaning ?? ""}</Text>

          <View style={styles.metricDivider} />

          <Text style={styles.metricLabelStrong}>Current read</Text>
          <Text style={styles.insightText}>{signal?.summary ?? ""}</Text>
        </View>

        <View style={rowStyle}>
          <View style={[styles.smallCard, !isCompact && styles.cardGap, isCompact && styles.smallCardCompact]}>
            <Text style={styles.smallLabel}>Cycle Position</Text>
            <View
              style={[
                styles.statusPill,
                { backgroundColor: `${getPillColor(signal?.cyclePosition ?? "Mid Cycle")}22` },
              ]}
            >
              <Text
                style={[
                  styles.statusText,
                  { color: getPillColor(signal?.cyclePosition ?? "Mid Cycle") },
                ]}
              >
                {signal?.cyclePosition ?? "Mid Cycle"}
              </Text>
            </View>
            <Text style={styles.helpTextMini}>
              Shows where BTC likely sits inside the broader cycle rather than just the current move.
            </Text>
          </View>

          <View style={[styles.smallCard, isCompact && styles.smallCardCompact]}>
            <Text style={styles.smallLabel}>Market State</Text>
            <View
              style={[
                styles.statusPill,
                { backgroundColor: `${getPillColor(signal?.marketState ?? "Fair Value")}22` },
              ]}
            >
              <Text
                style={[
                  styles.statusText,
                  { color: getPillColor(signal?.marketState ?? "Fair Value") },
                ]}
              >
                {signal?.marketState ?? "Fair Value"}
              </Text>
            </View>
            <Text style={styles.helpTextMini}>
              A simplified valuation read: cheap, fair, or overheated relative to current structure.
            </Text>
          </View>
        </View>

        <View style={rowStyle}>
          <View style={[styles.smallCard, !isCompact && styles.cardGap, isCompact && styles.smallCardCompact]}>
            <Text style={styles.smallLabel}>Holder Behavior</Text>
            <View
              style={[
                styles.statusPill,
                { backgroundColor: `${getPillColor(signal?.holderBehavior ?? "Neutral")}22` },
              ]}
            >
              <Text
                style={[
                  styles.statusText,
                  { color: getPillColor(signal?.holderBehavior ?? "Neutral") },
                ]}
              >
                {signal?.holderBehavior ?? "Neutral"}
              </Text>
            </View>
            <Text style={styles.helpTextMini}>
              A simplified smart-money style read based on structure, sentiment and recent behavior.
            </Text>
          </View>

          <View style={[styles.smallCard, isCompact && styles.smallCardCompact]}>
            <Text style={styles.smallLabel}>Entry Risk</Text>
            <View
              style={[
                styles.statusPill,
                { backgroundColor: `${getPillColor(signal?.entryRisk ?? "Medium")}22` },
              ]}
            >
              <Text
                style={[
                  styles.statusText,
                  { color: getPillColor(signal?.entryRisk ?? "Medium") },
                ]}
              >
                {signal?.entryRisk ?? "Medium"}
              </Text>
            </View>
            <Text style={styles.helpTextMini}>
              A quick read of how forgiving the current entry zone looks for new positioning.
            </Text>
          </View>
        </View>

        <PremiumGate
          hasAccess={hasPremiumAccess}
          title="Unlock Pro Positioning"
          subtitle="See the exact investor stance behind the current signal and how to act under current conditions."
          bullets={[
            "Clear positioning guidance",
            "Entry timing and risk context",
            "What the current setup supports",
            "When patience matters more than action",
          ]}
        >
        <View style={styles.card}>
          <Text style={styles.cardTitle}>{signal?.positioning.title ?? "Positioning Strategy"}</Text>
          <Text style={styles.helpTextBlock}>{signal?.positioning.intro ?? ""}</Text>

          <View
            style={[
              styles.signalPill,
              { backgroundColor: `${getPillColor(signal?.positioning.stance ?? "Wait for lower entries")}22` },
            ]}
          >
            <Text
              style={[
                styles.signalPillText,
                { color: getPillColor(signal?.positioning.stance ?? "Wait for lower entries") },
              ]}
            >
              {signal?.positioning.stance ?? "Wait for lower entries"}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <Text style={styles.metricLabelStrong}>How to act</Text>
          <Text style={styles.insightText}>{signal?.positioning.action ?? ""}</Text>

          <View style={styles.metricDivider} />

          <Text style={styles.metricLabelStrong}>Why this stance</Text>
          <Text style={styles.insightText}>{signal?.positioning.rationale ?? ""}</Text>

          <View style={styles.metricDivider} />

          <Text
            style={[
              styles.metricValue,
              {
                color: signal?.antiFomoActive ? "#ff5c5c" : "#00d09c",
                textAlign: "left",
                maxWidth: "100%",
              },
            ]}
          >
            Anti-FOMO Filter: {signal?.antiFomoActive ? "Active" : "Inactive"}
          </Text>
        </View>
        </PremiumGate>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Market Structure</Text>

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Trend</Text>
            <Text
              style={[
                styles.metricValue,
                { color: getPillColor(signal?.marketStructure.trend ?? "Range") },
              ]}
            >
              {signal?.marketStructure.trend ?? "Range"}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Volatility</Text>
            <Text
              style={[
                styles.metricValue,
                { color: getPillColor(signal?.marketStructure.volatility ?? "Low") },
              ]}
            >
              {signal?.marketStructure.volatility ?? "Low"}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Liquidity</Text>
            <Text
              style={[
                styles.metricValue,
                { color: getPillColor(signal?.marketStructure.liquidity ?? "Neutral") },
              ]}
            >
              {signal?.marketStructure.liquidity ?? "Neutral"}
            </Text>
          </View>
        </View>

        <View style={rowStyle}>
          <View style={[styles.smallCard, !isCompact && styles.cardGap, isCompact && styles.smallCardCompact]}>
            <Text style={styles.smallLabel}>Fear & Greed</Text>
            <View style={[styles.statusPill, { backgroundColor: `${fearGreedColor}22` }]}>
              <Text style={[styles.statusText, { color: fearGreedColor }]}>
                {fearGreedValue > 0 ? `${fearGreedValue} · ${fearGreedLabel}` : "Unavailable"}
              </Text>
            </View>
            <Text style={styles.helpTextMini}>
              Extreme fear stays green for investors. Greed and extreme greed are risk colors.
            </Text>
            <Text style={{ color: "#7c8aa5", fontSize: 10, marginTop: 6 }}>Source: Alternative.me</Text>
          </View>

          <View style={[styles.smallCard, !isCompact && styles.cardGap, isCompact && styles.smallCardCompact]}>
            <Text style={styles.smallLabel}>BTC Dominance</Text>
            <View style={[styles.statusPill, { backgroundColor: "rgba(245,185,66,0.14)" }]}>
              <Text style={[styles.statusText, { color: "#f5b942" }]}>
                {btcDom > 0 ? `${btcDom.toFixed(1)}%` : "—"}
              </Text>
            </View>
            <Text style={styles.helpTextMini}>
              {btcDom > 0
                ? domChange >= 0
                  ? "BTC share of total market cap is rising."
                  : "BTC share of market cap is easing."
                : "Using last available dominance reading."}
            </Text>
          </View>

          <View style={[styles.smallCard, isCompact && styles.smallCardCompact]}>
            <Text style={styles.smallLabel}>Volume Regime</Text>
            <View style={[styles.statusPill, { backgroundColor: `${getPillColor(volumeRegime.label)}22` }]}>
              <Text style={[styles.statusText, { color: getPillColor(volumeRegime.label) }]}>
                {volumeRegime.label}
              </Text>
            </View>
            <Text style={styles.helpTextMini}>{volumeRegime.note}</Text>
          </View>
        </View>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Investor Insight</Text>
          <Text style={styles.insightText}>{signal?.tone ?? ""}</Text>

          <View style={styles.metricDivider} />

          <Text style={styles.insightText}>{signal?.detail ?? ""}</Text>

          <View style={styles.metricDivider} />

          <Text style={styles.metricLabelStrong}>Why the model says that</Text>
          <Text style={styles.reasonText}>• {signal?.why1 ?? ""}</Text>
          <Text style={styles.reasonText}>• {signal?.why2 ?? ""}</Text>
          <Text style={styles.reasonText}>• {signal?.why3 ?? ""}</Text>
        </View>
      </ScrollView>
    </SafeAreaView>
  );
}

const styles = StyleSheet.create({
  safeArea: {
    flex: 1,
    backgroundColor: "#07111f",
  },
  container: {
    flex: 1,
    backgroundColor: "#07111f",
  },
  content: {
    paddingHorizontal: 16,
    paddingTop: 10,
    paddingBottom: 120,
    width: "100%",
    maxWidth: 880,
    alignSelf: "center",
  },
  contentCompact: {
    paddingHorizontal: 12,
    width: "100%",
    maxWidth: "100%",
    alignSelf: "stretch",
  },
  loadingWrap: {
    flex: 1,
    backgroundColor: "#07111f",
    justifyContent: "center",
    alignItems: "center",
    padding: 24,
  },
  loadingTitle: {
    color: "#ffffff",
    fontSize: 24,
    fontWeight: "800",
    marginBottom: 8,
  },
  loadingText: {
    color: "#94a3b8",
    fontSize: 14,
    textAlign: "center",
  },
  headerRow: {
    flexDirection: "row",
    justifyContent: "space-between",
    alignItems: "center",
    marginBottom: 12,
    width: "100%",
  },
  headerLeft: {
    flex: 1,
    paddingRight: 10,
  },
  brand: {
    color: "#ffffff",
    fontSize: 24,
    fontWeight: "800",
    letterSpacing: 0.1,
    marginBottom: 8,
  },
  brandCompact: {
    fontSize: 22,
  },
  headerSub: {
    color: "#94a3b8",
    fontSize: 12,
    marginTop: 2,
  },
  headerSubCompact: {
    fontSize: 11,
  },
  screenTitle: {
    color: "#ffffff",
    fontSize: 24,
    fontWeight: "800",
    letterSpacing: 0.1,
    marginTop: 2,
  },
  screenTitleCompact: {
    fontSize: 22,
  },
  liveWrap: {
    flexDirection: "row",
    alignItems: "center",
    backgroundColor: "#101b2d",
    borderRadius: 999,
    paddingHorizontal: 10,
    paddingVertical: 6,
  },
  liveWrapCompact: {
    paddingHorizontal: 8,
    paddingVertical: 5,
  },
  liveDot: {
    width: 10,
    height: 10,
    borderRadius: 99,
    marginRight: 8,
  },
  liveText: {
    color: "#ffffff",
    fontSize: 11,
    fontWeight: "800",
    letterSpacing: 0.4,
  },
  heroCard: {
    backgroundColor: "#0d1728",
    borderRadius: 18,
    padding: 15,
    marginBottom: 12,
    borderWidth: 1,
    borderColor: "#182338",
  },
  heroTopRow: {
    flexDirection: "row",
    justifyContent: "space-between",
    alignItems: "flex-start",
  },
  heroLabel: {
    color: "#ffffff",
    fontSize: 16,
    fontWeight: "800",
    marginBottom: 8,
  },
  heroPrice: {
    color: "#ffffff",
    fontSize: 28,
    fontWeight: "800",
    marginTop: 8,
  },
  heroPriceCompact: {
    fontSize: 24,
  },
  heroHint: {
    color: "#7c8aa5",
    fontSize: 11,
    marginTop: 10,
  },
  changeBadge: {
    alignSelf: "flex-start",
    borderRadius: 999,
    paddingHorizontal: 12,
    paddingVertical: 8,
  },
  changeBadgeText: {
    fontSize: 11,
    fontWeight: "800",
  },
  row: {
    flexDirection: "row",
    marginBottom: 12,
  },
  compactRowStack: {
    marginBottom: 12,
  },
  cardGap: {
    marginRight: 8,
  },
  smallCard: {
    flex: 1,
    backgroundColor: "#0d1728",
    borderRadius: 15,
    padding: 14,
    borderWidth: 1,
    borderColor: "#182338",
  },
  smallCardCompact: {
    marginBottom: 12,
  },
  smallLabel: {
    color: "#94a3b8",
    fontSize: 11,
    marginBottom: 10,
  },
  helpTextMini: {
    color: "#94a3b8",
    fontSize: 10,
    lineHeight: 15,
    marginTop: 10,
  },
  card: {
    backgroundColor: "#0d1728",
    borderRadius: 15,
    padding: 15,
    marginBottom: 12,
    borderWidth: 1,
    borderColor: "#182338",
  },
  cardTitle: {
    color: "#ffffff",
    fontSize: 16,
    fontWeight: "800",
    marginBottom: 10,
  },
  helpTextBlock: {
    color: "#7c8aa5",
    fontSize: 11,
    lineHeight: 16,
    marginBottom: 10,
  },
  signalTopRow: {
    flexDirection: "row",
    justifyContent: "space-between",
    alignItems: "center",
    marginBottom: 10,
  },
  signalPill: {
    alignSelf: "flex-start",
    borderRadius: 999,
    paddingHorizontal: 12,
    paddingVertical: 8,
  },
  signalPillText: {
    fontSize: 12,
    fontWeight: "800",
  },
  metaPillRow: {
    flexDirection: "row",
    flexWrap: "wrap",
    marginBottom: 4,
  },
  convictionPill: {
    alignSelf: "flex-start",
    borderRadius: 999,
    paddingHorizontal: 10,
    paddingVertical: 6,
  },
  convictionText: {
    fontSize: 11,
    fontWeight: "800",
  },
  confidenceText: {
    color: "#d7dfed",
    fontSize: 12,
    fontWeight: "700",
    flexShrink: 1,
  },
  confidenceTextCompact: {
    fontSize: 11,
  },
  statusPill: {
    alignSelf: "flex-start",
    borderRadius: 999,
    paddingHorizontal: 12,
    paddingVertical: 8,
  },
  statusText: {
    fontSize: 11,
    fontWeight: "800",
  },
  metricRow: {
    flexDirection: "row",
    justifyContent: "space-between",
    alignItems: "flex-start",
  },
  metricLabel: {
    color: "#94a3b8",
    fontSize: 11,
    flex: 1,
    marginRight: 8,
  },
  metricLabelStrong: {
    color: "#ffffff",
    fontSize: 11,
    fontWeight: "800",
    marginBottom: 6,
  },
  metricValue: {
    color: "#ffffff",
    fontSize: 12,
    fontWeight: "800",
    textAlign: "right",
    flexShrink: 1,
    maxWidth: "52%",
  },
  metricDivider: {
    height: 1,
    backgroundColor: "#182338",
    marginVertical: 10,
  },
  insightText: {
    color: "#d7dfed",
    fontSize: 12,
    lineHeight: 18,
  },
  reasonText: {
    color: "#d7dfed",
    fontSize: 12,
    lineHeight: 18,
    marginTop: 2,
  },
});
