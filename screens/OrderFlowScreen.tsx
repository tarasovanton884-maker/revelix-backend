import React, { useEffect, useMemo, useState } from "react";
import {
  RefreshControl,
  ScrollView,
  StyleSheet,
  Text,
  View,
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

type OrderFlowData = {
  price: number;
  change24h: number;
  high7d: number;
  low7d: number;
  high14d: number;
  low14d: number;
  high30d: number;
  low30d: number;
  high90d: number;
  low90d: number;
  perf7d: number;
  perf30d: number;
  perf90d: number;
  atr14Pct: number;
  atr30Pct: number;
  rangePos30: number;
  rangePos90: number;
  nearTermHigh: number;
  nearTermLow: number;
  shortVolatilityPct: number;
};

type LiquidityLevel = {
  label: string;
  level: number;
  distancePct: number;
  density: string;
  color: string;
};

type LiquidityLadder = {
  above: LiquidityLevel[];
  below: LiquidityLevel[];
  structureLabel: string;
  structureNote: string;
  bias: string;
  reactionRisk: string;
};

type PressureResult = {
  label: string;
  bias: string;
  score: number;
  note: string;
};

type TrapResult = {
  longTrap: string;
  shortTrap: string;
  crowdedSide: string;
  note: string;
};

type WyckoffResult = {
  phase: string;
  confidence: string;
  stage: string;
  rangeState: string;
  momentumState: string;
  volatilityState: string;
  note: string;
  scoreGap: number;
};

type ReasoningRow = {
  label: string;
  value: string;
  color?: string;
};

type SignalInterpretationResult = {
  title: string;
  flowTone: string;
  investorRead: string;
  confirmationNeed: string;
  body: string;
};

function average(values: number[]): number {
  const valid = values.filter((v) => Number.isFinite(v));
  if (!valid.length) return 0;
  return valid.reduce((sum, v) => sum + v, 0) / valid.length;
}

function percentChange(current: number, previous: number): number {
  if (!Number.isFinite(current) || !Number.isFinite(previous) || previous <= 0) {
    return 0;
  }
  return ((current - previous) / previous) * 100;
}

function minOf(values: number[]): number {
  const valid = values.filter((v) => Number.isFinite(v) && v > 0);
  if (!valid.length) return 0;
  return Math.min(...valid);
}

function maxOf(values: number[]): number {
  const valid = values.filter((v) => Number.isFinite(v) && v > 0);
  if (!valid.length) return 0;
  return Math.max(...valid);
}

function clamp(value: number, min: number, max: number): number {
  return Math.max(min, Math.min(max, value));
}

function getCloseAtOffset(closes: number[], offsetFromEnd: number): number {
  if (closes.length <= offsetFromEnd) return 0;
  return closes[closes.length - 1 - offsetFromEnd];
}

function formatMoney(value: number): string {
  if (!Number.isFinite(value)) return "$0";
  return `$${Math.round(value).toLocaleString("en-US")}`;
}

function formatPercent(value: number): string {
  if (!Number.isFinite(value)) return "0.00%";
  return `${value >= 0 ? "+" : ""}${value.toFixed(2)}%`;
}

function getPercentColor(value: number): string {
  if (value > 0) return "#00d09c";
  if (value < 0) return "#ff5c5c";
  return "#f5b942";
}


function getRiskBadgeColor(label: string): string {
  if (label === "Low") return "#00d09c";
  if (label === "Medium") return "#f5b942";
  if (label === "High" || label === "Very High" || label === "Elevated") return "#ff5c5c";
  return getBadgeColor(label);
}

function getBadgeColor(label: string): string {
  const green = [
    "Upside Pull",
    "Demand-Dominant",
    "Accum Zone",
    "Markup",
    "Low",
    "High",
    "Supportive",
    "Constructive",
    "Open Space Above",
    "Compressed Below",
    "Buyers",
    "Improving",
    "Contracting",
    "Lower Range",
    "Constructive Flow",
    "Market-supportive",
    "Recovery-aligned",
  ];

  const red = [
    "Downside Pull",
    "Supply-Dominant",
    "Markdown",
    "Distribution",
    "Elevated",
    "Very High",
    "Fragile",
    "Risk-Off",
    "Compressed Above",
    "Open Space Below",
    "Sellers",
    "Weakening",
    "Expanding",
    "Upper Range",
    "Fragile Flow",
    "Risk-sensitive",
    "Sell-off aligned",
  ];

  if (green.includes(label)) return "#00d09c";
  if (red.includes(label)) return "#ff5c5c";
  return "#f5b942";
}

async function getOrderFlowData(): Promise<OrderFlowData> {
  const response = await fetch(`${BACKEND_URL}/api/order-flow`);

  if (!response.ok) {
    throw new Error("Order flow backend request failed");
  }

  const backend = await response.json();

  return {
    price: Number(backend?.price ?? 0),
    change24h: Number(backend?.change24h ?? 0),
    high7d: Number(backend?.high7d ?? 0),
    low7d: Number(backend?.low7d ?? 0),
    high14d: Number(backend?.high14d ?? 0),
    low14d: Number(backend?.low14d ?? 0),
    high30d: Number(backend?.high30d ?? 0),
    low30d: Number(backend?.low30d ?? 0),
    high90d: Number(backend?.high90d ?? 0),
    low90d: Number(backend?.low90d ?? 0),
    perf7d: Number(backend?.perf7d ?? 0),
    perf30d: Number(backend?.perf30d ?? 0),
    perf90d: Number(backend?.perf90d ?? 0),
    atr14Pct: Number(backend?.atr14Pct ?? 0),
    atr30Pct: Number(backend?.atr30Pct ?? 0),
    rangePos30: Number(backend?.rangePos30 ?? 0),
    rangePos90: Number(backend?.rangePos90 ?? 0),
    nearTermHigh: Number(backend?.nearTermHigh ?? 0),
    nearTermLow: Number(backend?.nearTermLow ?? 0),
    shortVolatilityPct: Number(backend?.shortVolatilityPct ?? 0),
  };
}

function getDensityLabel(distancePct: number, atr14Pct: number): string {
  if (distancePct <= atr14Pct * 0.9) return "High";
  if (distancePct <= atr14Pct * 1.8) return "Medium";
  return "Low";
}

function dedupeLevels(levels: number[]): number[] {
  const sorted = [...levels].sort((a, b) => a - b);
  const out: number[] = [];

  for (const level of sorted) {
    if (!out.length) {
      out.push(level);
      continue;
    }

    const last = out[out.length - 1];
    const diffPct = last > 0 ? Math.abs((level - last) / last) * 100 : 0;

    if (diffPct > 0.35) {
      out.push(level);
    }
  }

  return out;
}

function buildLiquidityLadder(
  price: number,
  high7d: number,
  low7d: number,
  high14d: number,
  low14d: number,
  high30d: number,
  low30d: number,
  high90d: number,
  low90d: number,
  nearTermHigh: number,
  nearTermLow: number,
  atr14Pct: number
): LiquidityLadder {
  const rawAbove = dedupeLevels(
    [nearTermHigh, high7d, high14d, high30d, high90d].filter((level) => level > price)
  ).sort((a, b) => a - b);

  const rawBelow = dedupeLevels(
    [nearTermLow, low7d, low14d, low30d, low90d].filter((level) => level < price)
  ).sort((a, b) => b - a);

  const minimumStepPct = Math.max(atr14Pct * 1.35, 3.5);

  while (rawAbove.length < 3) {
    const last = rawAbove[rawAbove.length - 1] ?? price;
    rawAbove.push(last * (1 + minimumStepPct / 100));
  }

  while (rawBelow.length < 3) {
    const last = rawBelow[rawBelow.length - 1] ?? price;
    rawBelow.push(Math.max(last * (1 - minimumStepPct / 100), price * 0.5));
  }

  const above = rawAbove.slice(0, 3).map((level, index) => {
    const distancePct = price > 0 ? ((level - price) / price) * 100 : 0;
    return {
      label: index === 0 ? "Nearest" : index === 1 ? "Next Cluster" : "Major Cluster",
      level,
      distancePct,
      density: getDensityLabel(distancePct, atr14Pct),
      color: "#ff5c5c",
    };
  });

  const below = rawBelow.slice(0, 3).map((level, index) => {
    const distancePct = price > 0 ? ((price - level) / price) * 100 : 0;
    return {
      label: index === 0 ? "Nearest" : index === 1 ? "Next Cluster" : "Major Cluster",
      level,
      distancePct,
      density: getDensityLabel(distancePct, atr14Pct),
      color: "#00d09c",
    };
  });

  const nearestAbove = above[0]?.distancePct ?? 999;
  const nearestBelow = below[0]?.distancePct ?? 999;

  let structureLabel = "Balanced";
  let structureNote =
    "Liquidity looks relatively balanced on both sides, so the market may stay rotational until one side becomes more actionable.";
  let bias = "Mixed";
  let reactionRisk = "Medium";

  if (nearestAbove < nearestBelow * 0.72) {
    structureLabel = "Open Space Above";
    structureNote =
      "Upside liquidity is more actionable than downside liquidity. This often creates a cleaner path for a liquidity push upward before the market meets stronger reaction zones.";
    bias = "Supportive";
    reactionRisk = "Medium";
  } else if (nearestBelow < nearestAbove * 0.72) {
    structureLabel = "Open Space Below";
    structureNote =
      "Downside liquidity is more actionable than upside liquidity. This often creates a cleaner path for a lower sweep before stronger support or absorption becomes relevant.";
    bias = "Risk-Off";
    reactionRisk = "High";
  } else if (above[0]?.density === "High" && below[0]?.density !== "High") {
    structureLabel = "Compressed Above";
    structureNote =
      "The nearest actionable liquidity is concentrated above current price. That can pull the market upward first, but it can also create faster rejection risk once reached.";
    bias = "Constructive";
    reactionRisk = "High";
  } else if (below[0]?.density === "High" && above[0]?.density !== "High") {
    structureLabel = "Compressed Below";
    structureNote =
      "The nearest actionable liquidity is concentrated below current price. That can pull the market downward first, but it can also set up a local reaction after the sweep.";
    bias = "Fragile";
    reactionRisk = "High";
  }

  return {
    above,
    below,
    structureLabel,
    structureNote,
    bias,
    reactionRisk,
  };
}

function getPressureResult(
  upsideDistance: number,
  downsideDistance: number,
  perf7d: number,
  perf30d: number,
  rangePos30: number
): PressureResult {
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

  if (diff > 1.4) {
    return {
      label: "Upside Pull",
      bias: "Demand-Dominant",
      score: diff,
      note:
        "The nearest and more actionable liquidity looks skewed upward, which suggests price may still be drawn toward overhead liquidity first.",
    };
  }

  if (diff < -1.4) {
    return {
      label: "Downside Pull",
      bias: "Supply-Dominant",
      score: Math.abs(diff),
      note:
        "The nearest and more actionable liquidity looks skewed downward, which suggests the market may still be vulnerable to lower-side sweeps first.",
    };
  }

  return {
    label: "Balanced Pull",
    bias: "Mixed",
    score: Math.abs(diff),
    note:
      "Liquidity attraction looks mixed rather than strongly one-sided, so the market may stay rotational until stronger pressure appears.",
  };
}

function getTrapEngine(
  perf7d: number,
  perf30d: number,
  rangePos30: number,
  shortVolatilityPct: number
): TrapResult {
  let longTrap = "Low";
  let shortTrap = "Low";
  let crowdedSide = "Balanced";
  let note =
    "Trap pressure currently looks balanced, which means neither side appears severely overcrowded.";

  if (rangePos30 > 72 && perf30d > 6 && perf7d < 0) {
    longTrap = "High";
    shortTrap = "Low";
    crowdedSide = "Buyers";
    note =
      "The market is elevated in range position, but shorter momentum is already fading. That often increases the risk of a long-side trap.";
  } else if (rangePos30 > 62 && perf30d > 4) {
    longTrap = "Medium";
    crowdedSide = "Buyers";
  }

  if (rangePos30 < 32 && perf30d < -6 && perf7d > 0) {
    shortTrap = "High";
    if (longTrap !== "High") longTrap = "Low";
    crowdedSide = "Sellers";
    note =
      "The market is depressed in range position, but shorter momentum is trying to improve. That often increases the risk of a short-side trap.";
  } else if (rangePos30 < 40 && perf30d < -4) {
    shortTrap = "Medium";
    if (crowdedSide === "Balanced") crowdedSide = "Sellers";
  }

  if (shortVolatilityPct > 4.5 && longTrap === "Low" && shortTrap === "Low") {
    crowdedSide = "Balanced";
    note =
      "Volatility is elevated, so even without a clear crowding signal, fast squeeze risk remains relevant on both sides.";
  }

  return {
    longTrap,
    shortTrap,
    crowdedSide,
    note,
  };
}

function getWyckoffEngine(
  perf7d: number,
  perf30d: number,
  perf90d: number,
  rangePos30: number,
  rangePos90: number,
  atr14Pct: number,
  atr30Pct: number
): WyckoffResult {
  let accumulationScore = 0;
  let markupScore = 0;
  let distributionScore = 0;
  let markdownScore = 0;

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
    {
      phase: "Accum Zone",
      score: accumulationScore,
      note:
        "The market looks more like a lower-range absorption environment where supply may be getting processed rather than a clean trend phase.",
    },
    {
      phase: "Markup",
      score: markupScore,
      note:
        "Momentum, range position and follow-through suggest the market is behaving more like an advancing markup phase.",
    },
    {
      phase: "Distribution",
      score: distributionScore,
      note:
        "The market is elevated in range position and follow-through is fading, which can fit a distribution-style environment.",
    },
    {
      phase: "Markdown",
      score: markdownScore,
      note:
        "Negative momentum and weak range position suggest the market is behaving more like a markdown phase than a stable base.",
    },
  ].sort((a, b) => b.score - a.score);

  const best = scored[0];
  const second = scored[1];
  const gap = best.score - second.score;

  let confidence = "Low";
  if (gap >= 2.2) confidence = "High";
  else if (gap >= 1.0) confidence = "Medium";

  let stage = "Developing";
  if (best.phase === "Accumulation") {
    stage = rangePos30 < 28 ? "Early" : rangePos30 < 45 ? "Mature" : "Late";
  } else if (best.phase === "Markup") {
    stage = perf7d > 0 && perf30d > 8 ? "Expanding" : "Early";
  } else if (best.phase === "Distribution") {
    stage = perf7d < 0 ? "Mature" : "Early";
  } else if (best.phase === "Markdown") {
    stage = perf30d < -10 ? "Expanding" : "Early";
  }

  const rangeState =
    rangePos30 < 35
      ? "Lower Range"
      : rangePos30 > 65
      ? "Upper Range"
      : "Mid Range";

  const momentumState =
    perf30d > 4 && perf7d > 0
      ? "Improving"
      : perf30d < -4 || perf7d < 0
      ? "Weakening"
      : "Mixed";

  const volatilityState =
    atr14Pct < atr30Pct
      ? "Contracting"
      : atr14Pct > atr30Pct * 1.08
      ? "Expanding"
      : "Stable";

  return {
    phase: best.phase,
    confidence,
    stage,
    rangeState,
    momentumState,
    volatilityState,
    note: best.note,
    scoreGap: gap,
  };
}

function getFlowReasoning(
  upsideDistance: number,
  downsideDistance: number,
  pressureLabel: string,
  trapLong: string,
  trapShort: string,
  wyckoff: string,
  atr14Pct: number,
  rangePos30: number
): ReasoningRow[] {
  return [
    {
      label: "Nearest Upside Liquidity",
      value: `${upsideDistance.toFixed(2)}%`,
      color: "#ff5c5c",
    },
    {
      label: "Nearest Downside Liquidity",
      value: `${downsideDistance.toFixed(2)}%`,
      color: "#00d09c",
    },
    {
      label: "Pressure Regime",
      value: pressureLabel,
      color: getBadgeColor(pressureLabel),
    },
    {
      label: "Long Trap Risk",
      value: trapLong,
      color: getBadgeColor(trapLong),
    },
    {
      label: "Short Trap Risk",
      value: trapShort,
      color: getBadgeColor(trapShort),
    },
    {
      label: "Wyckoff State",
      value: wyckoff,
      color: getBadgeColor(wyckoff),
    },
    {
      label: "Short-Term Volatility",
      value: formatPercent(atr14Pct),
      color: atr14Pct > 3 ? "#ff5c5c" : "#00d09c",
    },
    {
      label: "30D Range Position",
      value: `${clamp(rangePos30, 0, 100).toFixed(1)}%`,
      color: "#f5b942",
    },
  ];
}

function getFlowInterpretation(
  pressureLabel: string,
  wyckoffPhase: string,
  longTrap: string,
  shortTrap: string
): SignalInterpretationResult {
  if (pressureLabel === "Upside Pull" && wyckoffPhase === "Accumulation") {
    return {
      title: "How to read this signal",
      flowTone: "Constructive Flow",
      investorRead: "Recovery-aligned",
      confirmationNeed: "Market-supportive",
      body:
        "The market is showing a constructive combination of lower-range absorption with liquidity attraction above. This does not guarantee immediate upside, but it does suggest the flow layer is becoming more supportive rather than purely defensive.",
    };
  }

  if (pressureLabel === "Downside Pull" && wyckoffPhase === "Markdown") {
    return {
      title: "How to read this signal",
      flowTone: "Fragile Flow",
      investorRead: "Sell-off aligned",
      confirmationNeed: "Risk-sensitive",
      body:
        "The market still looks vulnerable. Downside liquidity remains more actionable and the flow structure behaves more like markdown than stabilisation.",
    };
  }

  if (longTrap === "High") {
    return {
      title: "How to read this signal",
      flowTone: "Fragile Flow",
      investorRead: "Crowded upside",
      confirmationNeed: "Wait for cleaner reset",
      body:
        "The market is stretched enough for long-side crowding risk to matter. Even if the bigger trend remains positive, weak short-term follow-through can still punish late buyers.",
    };
  }

  if (shortTrap === "High") {
    return {
      title: "How to read this signal",
      flowTone: "Constructive Flow",
      investorRead: "Short squeeze risk",
      confirmationNeed: "Needs macro support",
      body:
        "The market is depressed enough for short-side crowding risk to matter. This does not confirm a bigger reversal, but it does raise the probability of a squeeze or local rebound first.",
    };
  }

  return {
    title: "How to read this signal",
    flowTone: "Mixed Flow",
    investorRead: "Stay selective",
    confirmationNeed: "Needs broader confirmation",
    body:
      "Order Flow here should be read as a confirmation layer, not as a standalone decision. It helps investors judge whether the current market behaviour supports, weakens, or delays the bigger thesis from Market and Intelligence.",
  };
}

function getMarketLink(
  pressureLabel: string,
  wyckoffPhase: string
): string[] {
  if (pressureLabel === "Upside Pull" && (wyckoffPhase === "Accumulation" || wyckoffPhase === "Markup")) {
    return [
      "Use Market to check whether the broader phase also supports recovery or accumulation.",
      "Use Intelligence to confirm if Investor Attractiveness remains strong while flow improves.",
      "Watch whether Risk Level stays constructive as liquidity pressure leans upward.",
    ];
  }

  if (pressureLabel === "Downside Pull" || wyckoffPhase === "Markdown") {
    return [
      "Use Market to confirm whether the cycle still leans toward sell-off risk rather than confirmed bottoming.",
      "Use Intelligence to check whether Risk Level is deteriorating with the weaker flow picture.",
      "Watch if Investor Bias weakens as downside liquidity remains more actionable.",
    ];
  }

  return [
    "Use Market to confirm whether the macro phase is improving or still mixed.",
    "Use Intelligence to check whether attractiveness and risk remain aligned with this flow backdrop.",
    "Treat this screen as the timing layer, not the only layer.",
  ];
}

export default function OrderFlowScreen() {
  // PREMIUM ACCESS TOGGLE: change false -> true for local premium testing
  const hasPremiumAccess = true;
  const [data, setData] = useState<OrderFlowData | null>(null);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState("");
  const [lastUpdated, setLastUpdated] = useState<Date | null>(null);
  const [liveOn, setLiveOn] = useState(true);

  const loadData = async (): Promise<void> => {
    try {
      setError("");
      const result = await getOrderFlowData();
      setData(result);
      setLastUpdated(new Date());
    } catch (err) {
      console.log("Order Flow screen error:", err);
      setError("Failed to load order flow data");
    } finally {
      setLoading(false);
      setRefreshing(false);
    }
  };

  useEffect(() => {
    loadData();
    const interval = setInterval(() => {
      loadData();
    }, 15000);

    return () => clearInterval(interval);
  }, []);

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

  const derived = useMemo(() => {
    if (!data) return null;

    const ladder = buildLiquidityLadder(
      data.price,
      data.high7d,
      data.low7d,
      data.high14d,
      data.low14d,
      data.high30d,
      data.low30d,
      data.high90d,
      data.low90d,
      data.nearTermHigh,
      data.nearTermLow,
      data.atr14Pct
    );

    const pressure = getPressureResult(
      ladder.above[0]?.distancePct ?? 999,
      ladder.below[0]?.distancePct ?? 999,
      data.perf7d,
      data.perf30d,
      data.rangePos30
    );

    const traps = getTrapEngine(
      data.perf7d,
      data.perf30d,
      data.rangePos30,
      data.shortVolatilityPct
    );

    const wyckoff = getWyckoffEngine(
      data.perf7d,
      data.perf30d,
      data.perf90d,
      data.rangePos30,
      data.rangePos90,
      data.atr14Pct,
      data.atr30Pct
    );

    const reasoning = getFlowReasoning(
      ladder.above[0]?.distancePct ?? 0,
      ladder.below[0]?.distancePct ?? 0,
      pressure.label,
      traps.longTrap,
      traps.shortTrap,
      wyckoff.phase,
      data.atr14Pct,
      data.rangePos30
    );

    const interpretation = getFlowInterpretation(
      pressure.label,
      wyckoff.phase,
      traps.longTrap,
      traps.shortTrap
    );

    const marketLink = getMarketLink(pressure.label, wyckoff.phase);

    return {
      ladder,
      pressure,
      traps,
      wyckoff,
      reasoning,
      interpretation,
      marketLink,
    };
  }, [data]);

  if (loading && !data) {
    return (
      <SafeAreaView style={styles.safeArea} edges={["top"]}>
        <View style={styles.loadingWrap}>
          <Text style={styles.loadingTitle}>Order Flow</Text>
          <Text style={styles.loadingText}>Loading order flow view...</Text>
        </View>
      </SafeAreaView>
    );
  }

  if (error && !data) {
    return (
      <SafeAreaView style={styles.safeArea} edges={["top"]}>
        <View style={styles.loadingWrap}>
          <Text style={styles.loadingTitle}>Order Flow</Text>
          <Text style={[styles.loadingText, { color: "#ff5c5c" }]}>{error}</Text>
        </View>
      </SafeAreaView>
    );
  }

  const price = data?.price ?? 0;
  const change24h = data?.change24h ?? 0;
  const perf7d = data?.perf7d ?? 0;
  const perf30d = data?.perf30d ?? 0;
  const perf90d = data?.perf90d ?? 0;

  const momentumCards = [
    {
      label: "7D",
      value: perf7d,
      sub: perf7d > 0 ? "Short-term strength" : perf7d < 0 ? "Short-term pressure" : "Flat short-term",
    },
    {
      label: "30D",
      value: perf30d,
      sub: perf30d > 0 ? "Structure improving" : perf30d < 0 ? "Sell-off pressure" : "Structure mixed",
    },
    {
      label: "90D",
      value: perf90d,
      sub: perf90d > 0 ? "Broader strength" : perf90d < 0 ? "Broader weakness" : "Macro mixed",
    },
    {
      label: "ATR 14",
      value: data?.atr14Pct ?? 0,
      sub:
        (data?.atr14Pct ?? 0) > 3.5
          ? "Elevated volatility"
          : (data?.atr14Pct ?? 0) > 2
          ? "Moderate volatility"
          : "Contained volatility",
    },
  ];

  return (
    <SafeAreaView style={styles.safeArea} edges={["top"]}>
      <ScrollView
        style={styles.container}
        contentContainerStyle={styles.content}
        refreshControl={
          <RefreshControl
            refreshing={refreshing}
            onRefresh={onRefresh}
            tintColor="#ffffff"
          />
        }
      >
        <View style={styles.headerRow}>
          <View style={styles.headerLeft}>
            <Text style={styles.brand}>Order Flow</Text>
            <Text style={styles.headerSub}>Liquidity, traps and Wyckoff context</Text>
          </View>

          <View style={styles.liveWrap}>
            <View
              style={[
                styles.liveDot,
                { backgroundColor: liveOn ? "#00d09c" : "#ff5c5c" },
              ]}
            />
            <Text style={styles.liveText}>LIVE</Text>
          </View>
        </View>

        {error ? (
          <View style={styles.card}>
            <Text style={[styles.insightText, { color: "#ff5c5c" }]}>{error}</Text>
          </View>
        ) : null}

        <View style={styles.heroCard}>
          <Text style={styles.heroLabel}>Bitcoin Flow Snapshot</Text>

          <Text
            style={[
              styles.heroPrice,
              { color: change24h >= 0 ? "#00d09c" : "#ff5c5c" },
            ]}
          >
            {formatMoney(price)}
          </Text>

          <View
            style={[
              styles.changeBadge,
              {
                backgroundColor:
                  change24h >= 0
                    ? "rgba(0,208,156,0.14)"
                    : "rgba(255,92,92,0.14)",
              },
            ]}
          >
            <Text
              style={[
                styles.changeBadgeText,
                { color: change24h >= 0 ? "#00d09c" : "#ff5c5c" },
              ]}
            >
              {formatPercent(change24h)}
            </Text>
          </View>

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
          <Text style={styles.cardTitle}>Flow Momentum Context</Text>
          <Text style={styles.helpTextBlock}>
            Order Flow here is read through behaviour and positioning, not through raw exchange heatmaps.
          </Text>

          <View style={styles.performanceGrid}>
            {momentumCards.map((item) => (
              <View key={item.label} style={styles.performanceCard}>
                <Text style={styles.performanceLabel}>{item.label}</Text>
                <Text
                  style={[
                    styles.performanceValue,
                    { color: getPercentColor(item.value) },
                  ]}
                >
                  {formatPercent(item.value)}
                </Text>
                <Text style={styles.performanceSub}>{item.sub}</Text>
              </View>
            ))}
          </View>

          <View style={styles.metricDivider} />

          <Text style={styles.whyLabel}>Why this matters</Text>
          <Text style={styles.whyTextBlock}>
            This block gives the short, medium and broader behaviour backdrop behind the current flow picture. It helps distinguish a local move from a more meaningful shift.
          </Text>
        </View>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Liquidity Map</Text>
          <Text style={styles.helpTextBlock}>
            A ladder of the nearest actionable liquidity above and below current price, so investors can see both the immediate magnet and the next clusters beyond it.
          </Text>

          <Text style={styles.sectionMiniTitle}>Upside Liquidity</Text>
          {(derived?.ladder.above ?? []).map((item, index) => (
            <View key={`${item.label}-${index}`}>
              <View style={styles.metricRow}>
                <Text style={styles.metricLabel}>{item.label}</Text>
                <Text style={[styles.metricValue, { color: item.color }]}>
                  {formatMoney(item.level)}
                </Text>
              </View>

              <View style={styles.metricRowInline}>
                <Text style={styles.metricSub}>
                  Distance: {item.distancePct.toFixed(2)}%
                </Text>
                <Text style={[styles.metricSub, { color: "#ff5c5c" }]}>
                  Density: {item.density}
                </Text>
              </View>

              {index !== (derived?.ladder.above.length ?? 0) - 1 ? (
                <View style={styles.metricDivider} />
              ) : null}
            </View>
          ))}

          <View style={styles.metricDivider} />

          <Text style={styles.sectionMiniTitle}>Downside Liquidity</Text>
          {(derived?.ladder.below ?? []).map((item, index) => (
            <View key={`${item.label}-${index}`}>
              <View style={styles.metricRow}>
                <Text style={styles.metricLabel}>{item.label}</Text>
                <Text style={[styles.metricValue, { color: item.color }]}>
                  {formatMoney(item.level)}
                </Text>
              </View>

              <View style={styles.metricRowInline}>
                <Text style={styles.metricSub}>
                  Distance: {item.distancePct.toFixed(2)}%
                </Text>
                <Text style={[styles.metricSub, { color: "#00d09c" }]}>
                  Density: {item.density}
                </Text>
              </View>

              {index !== (derived?.ladder.below.length ?? 0) - 1 ? (
                <View style={styles.metricDivider} />
              ) : null}
            </View>
          ))}

          <View style={styles.metricDivider} />

          <View style={styles.wrapRow}>
            <View style={styles.wrapCard}>
              <Text style={styles.smallLabel}>Liquidity Structure</Text>
              <View
                style={[
                  styles.zoneBadgeWide,
                  { backgroundColor: `${getBadgeColor(derived?.ladder.structureLabel ?? "Balanced")}22` },
                ]}
              >
                <Text
                  style={[
                    styles.zoneBadgeTextWide,
                    { color: getBadgeColor(derived?.ladder.structureLabel ?? "Balanced") },
                  ]}
                >
                  {derived?.ladder.structureLabel ?? "Balanced"}
                </Text>
              </View>
              <Text style={styles.helpTextMini}>Overall shape of nearby liquidity.</Text>
            </View>

            <View style={styles.wrapCard}>
              <Text style={styles.smallLabel}>Structure Bias</Text>
              <View
                style={[
                  styles.zoneBadge,
                  { backgroundColor: `${getBadgeColor(derived?.ladder.bias ?? "Mixed")}22` },
                ]}
              >
                <Text
                  style={[
                    styles.zoneBadgeText,
                    { color: getBadgeColor(derived?.ladder.bias ?? "Mixed") },
                  ]}
                >
                  {derived?.ladder.bias ?? "Mixed"}
                </Text>
              </View>
              <Text style={styles.helpTextMini}>Reading of current directional lean.</Text>
            </View>

            <View style={[styles.wrapCard, { width: "100%" }]}>
              <Text style={styles.smallLabel}>Reaction Risk</Text>
              <View
                style={[
                  styles.zoneBadge,
                  { backgroundColor: `${getRiskBadgeColor(derived?.ladder.reactionRisk ?? "Medium")}22` },
                ]}
              >
                <Text
                  style={[
                    styles.zoneBadgeText,
                    { color: getRiskBadgeColor(derived?.ladder.reactionRisk ?? "Medium") },
                  ]}
                >
                  {derived?.ladder.reactionRisk ?? "Medium"}
                </Text>
              </View>
              <Text style={styles.helpTextMini}>How sharp the first reaction may be.</Text>
            </View>
          </View>

          <Text style={styles.insightText}>{derived?.ladder.structureNote ?? ""}</Text>

          <View style={styles.metricDivider} />

          <Text style={styles.whyLabel}>Why this matters</Text>
          <Text style={styles.whyTextBlock}>
            Nearest liquidity helps frame the current move. The second and third levels help investors understand what may matter next if the first magnet is reached or swept.
          </Text>

          <Text style={styles.whyLabel}>How investors read this</Text>
          <Text style={styles.whyTextBlock}>
            A ladder gives route context, not just one target. It helps distinguish the first likely pull from the broader path of market reactions.
          </Text>
        </View>

        <View style={styles.row}>
          <View style={[styles.smallCard, styles.cardGap]}>
            <Text style={styles.smallLabel}>Liquidity Pressure</Text>
            <View
              style={[
                styles.zoneBadge,
                { backgroundColor: `${getBadgeColor(derived?.pressure.label ?? "Mixed")}22` },
              ]}
            >
              <Text
                style={[
                  styles.zoneBadgeText,
                  { color: getBadgeColor(derived?.pressure.label ?? "Mixed") },
                ]}
               
              >
                {derived?.pressure.label ?? "Mixed"}
              </Text>
            </View>
            <Text style={styles.helpTextMini}>
              {derived?.pressure.bias ?? "Mixed"}
            </Text>
          </View>

          <View style={styles.smallCard}>
            <Text style={styles.smallLabel}>Pressure Strength</Text>
            <View style={[styles.zoneBadge, { backgroundColor: "rgba(245,185,66,0.14)" }]}>
              <Text style={[styles.zoneBadgeText, { color: "#f5b942" }]}>
                {(derived?.pressure.score ?? 0).toFixed(2)}
              </Text>
            </View>
            <Text style={styles.helpTextMini}>
              Larger score means the liquidity pull is less balanced.
            </Text>
          </View>
        </View>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Liquidity Pressure Note</Text>
          <Text style={styles.helpTextBlock}>
            Pressure is derived from which side of liquidity is more actionable relative to current momentum and range position.
          </Text>

          <Text style={styles.insightText}>{derived?.pressure.note ?? ""}</Text>
        </View>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Trap Engine</Text>
          <Text style={styles.helpTextBlock}>
            Detects when one side of the market may be getting crowded enough to become vulnerable to a squeeze or flush.
          </Text>

          <View style={styles.row}>
            <View style={[styles.smallCard, styles.cardGap]}>
              <Text style={styles.smallLabel}>Long Trap Risk</Text>
              <View
                style={[
                  styles.zoneBadge,
                  { backgroundColor: `${getBadgeColor(derived?.traps.longTrap ?? "Low")}22` },
                ]}
              >
                <Text
                  style={[
                    styles.zoneBadgeText,
                    { color: getBadgeColor(derived?.traps.longTrap ?? "Low") },
                  ]}
                >
                  {derived?.traps.longTrap ?? "Low"}
                </Text>
              </View>
              <Text style={styles.helpTextMini}>Risk of punishing late buyers.</Text>
            </View>

            <View style={[styles.smallCard, styles.cardGap]}>
              <Text style={styles.smallLabel}>Short Trap Risk</Text>
              <View
                style={[
                  styles.zoneBadge,
                  { backgroundColor: `${getBadgeColor(derived?.traps.shortTrap ?? "Low")}22` },
                ]}
              >
                <Text
                  style={[
                    styles.zoneBadgeText,
                    { color: getBadgeColor(derived?.traps.shortTrap ?? "Low") },
                  ]}
                >
                  {derived?.traps.shortTrap ?? "Low"}
                </Text>
              </View>
              <Text style={styles.helpTextMini}>Risk of punishing aggressive shorts.</Text>
            </View>

            <View style={styles.smallCard}>
              <Text style={styles.smallLabel}>Crowded Side</Text>
              <View
                style={[
                  styles.zoneBadge,
                  { backgroundColor: `${getBadgeColor(derived?.traps.crowdedSide ?? "Balanced")}22` },
                ]}
              >
                <Text
                  style={[
                    styles.zoneBadgeText,
                    { color: getBadgeColor(derived?.traps.crowdedSide ?? "Balanced") },
                  ]}
                >
                  {derived?.traps.crowdedSide ?? "Balanced"}
                </Text>
              </View>
              <Text style={styles.helpTextMini}>Which side looks more vulnerable now.</Text>
            </View>
          </View>

          <Text style={styles.insightText}>{derived?.traps.note ?? ""}</Text>

          <View style={styles.metricDivider} />

          <Text style={styles.whyLabel}>Why this matters</Text>
          <Text style={styles.whyTextBlock}>
            Crowded positioning often creates forced moves. Trap risk helps investors avoid confusing a squeeze with a genuine structural trend.
          </Text>
        </View>

        <View style={styles.row}>
          <View style={[styles.smallCard, styles.cardGap]}>
            <Text style={styles.smallLabel}>Wyckoff Phase</Text>
            <View
              style={[
                styles.zoneBadge,
                { backgroundColor: `${getBadgeColor(derived?.wyckoff.phase ?? "Neutral")}22` },
              ]}
            >
              <Text
                style={[
                  styles.zoneBadgeText,
                  { color: getBadgeColor(derived?.wyckoff.phase ?? "Neutral") },
                ]}
              >
                {derived?.wyckoff.phase ?? "Neutral"}
              </Text>
            </View>
            <Text style={styles.helpTextMini}>Behavioural reading of the current structure.</Text>
          </View>

          <View style={[styles.smallCard, styles.cardGap]}>
            <Text style={styles.smallLabel}>Wyckoff Confidence</Text>
            <View
              style={[
                styles.zoneBadge,
                { backgroundColor: `${getBadgeColor(derived?.wyckoff.confidence ?? "Low")}22` },
              ]}
            >
              <Text
                style={[
                  styles.zoneBadgeText,
                  { color: getBadgeColor(derived?.wyckoff.confidence ?? "Low") },
                ]}
              >
                {derived?.wyckoff.confidence ?? "Low"}
              </Text>
            </View>
            <Text style={styles.helpTextMini}>Alignment strength of behaviour inputs.</Text>
          </View>

          <View style={styles.smallCard}>
            <Text style={styles.smallLabel}>Wyckoff Stage</Text>
            <View style={[styles.zoneBadge, { backgroundColor: "rgba(245,185,66,0.14)" }]}>
              <Text
                style={[styles.zoneBadgeText, { color: "#f5b942" }]}
              >
                {derived?.wyckoff.stage ?? "Developing"}
              </Text>
            </View>
            <Text style={styles.helpTextMini}>How mature the current phase looks.</Text>
          </View>
        </View>
        <PremiumGate
          hasAccess={hasPremiumAccess}
          title="Unlock Pro Wyckoff Engine"
          subtitle="See the full Wyckoff engine read, including how structure, momentum and behavior fit together underneath the surface."
          bullets={[
            "Wyckoff engine breakdown",
            "Range and momentum context",
            "Flow interpretation and deeper read",
            "What the current structure may imply next",
          ]}
        >

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Wyckoff Engine</Text>
          <Text style={styles.helpTextBlock}>
            Wyckoff here is used as a structural behaviour layer — not as a hand-drawn pattern, but as a model of what capital appears to be doing inside the range.
          </Text>

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Range State</Text>
            <Text
              style={[
                styles.metricValue,
                { color: getBadgeColor(derived?.wyckoff.rangeState ?? "Mid Range") },
              ]}
            >
              {derived?.wyckoff.rangeState ?? "Mid Range"}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Momentum State</Text>
            <Text
              style={[
                styles.metricValue,
                { color: getBadgeColor(derived?.wyckoff.momentumState ?? "Mixed") },
              ]}
            >
              {derived?.wyckoff.momentumState ?? "Mixed"}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Volatility State</Text>
            <Text
              style={[
                styles.metricValue,
                { color: getBadgeColor(derived?.wyckoff.volatilityState ?? "Stable") },
              ]}
            >
              {derived?.wyckoff.volatilityState ?? "Stable"}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Wyckoff Score Gap</Text>
            <Text style={[styles.metricValue, { color: "#f5b942" }]}>
              {(derived?.wyckoff.scoreGap ?? 0).toFixed(2)}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <Text style={styles.insightText}>{derived?.wyckoff.note ?? ""}</Text>

          <View style={styles.metricDivider} />

          <Text style={styles.whyLabel}>Why this matters</Text>
          <Text style={styles.whyTextBlock}>
            Market tells you the macro phase. Wyckoff tells you what behaviour is forming inside that phase right now.
          </Text>

          <Text style={styles.whyLabel}>How investors read this</Text>
          <Text style={styles.whyTextBlock}>
            Accumulation and Markup tend to support constructive theses. Markdown and Distribution usually require more caution.
          </Text>
        </View>
        </PremiumGate>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Flow Reasoning</Text>
          <Text style={styles.helpTextBlock}>
            These live behavioural inputs explain why the current flow reading looks the way it does.
          </Text>

          {(derived?.reasoning ?? []).map((row, index) => (
            <View key={`${row.label}-${index}`}>
              <View style={styles.metricRow}>
                <Text style={styles.metricLabel}>{row.label}</Text>
                <Text
                  style={[
                    styles.metricValue,
                    row.color ? { color: row.color } : null,
                  ]}
                >
                  {row.value}
                </Text>
              </View>

              {index !== (derived?.reasoning.length ?? 0) - 1 ? (
                <View style={styles.metricDivider} />
              ) : null}
            </View>
          ))}
        </View>
        <PremiumGate
          hasAccess={hasPremiumAccess}
          title="Unlock Pro Flow Read"
          subtitle="See the deeper order flow interpretation behind the visible surface signal."
          bullets={[
            "Real flow interpretation",
            "Why liquidity matters here",
            "Behavior under the current structure",
            "How investors may read this setup",
          ]}
        >

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Flow Interpretation</Text>
          <Text style={styles.helpTextBlock}>
            A practical investor-style explanation of what the combined flow picture currently suggests.
          </Text>

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Flow Tone</Text>
            <View
              style={[
                styles.zoneBadge,
                {
                  backgroundColor: `${getBadgeColor(
                    derived?.interpretation.flowTone ?? "Mixed Flow"
                  )}22`,
                },
              ]}
            >
              <Text
                style={[
                  styles.zoneBadgeText,
                  {
                    color: getBadgeColor(
                      derived?.interpretation.flowTone ?? "Mixed Flow"
                    ),
                  },
                ]}
              >
                {derived?.interpretation.flowTone ?? "Mixed Flow"}
              </Text>
            </View>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Investor Read</Text>
            <Text style={styles.metricValue}>
              {derived?.interpretation.investorRead ?? "Stay selective"}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Confirmation Need</Text>
            <Text style={styles.metricValue}>
              {derived?.interpretation.confirmationNeed ?? "Needs broader confirmation"}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <Text style={styles.metricLabelStrong}>
            {derived?.interpretation.title ?? ""}
          </Text>
          <Text style={styles.insightText}>{derived?.interpretation.body ?? ""}</Text>
        </View>
        </PremiumGate>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Link To Market</Text>
          <Text style={styles.helpTextBlock}>
            Use Market and Intelligence to judge whether the current flow picture confirms or weakens the bigger thesis.
          </Text>

          {(derived?.marketLink ?? []).map((item, index) => (
            <View key={`${item}-${index}`}>
              <Text style={styles.reasonText}>• {item}</Text>
              {index !== (derived?.marketLink.length ?? 0) - 1 ? (
                <View style={styles.metricDivider} />
              ) : null}
            </View>
          ))}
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
    padding: 14,
    paddingTop: 8,
    paddingBottom: 28,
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
  },
  headerSub: {
    color: "#94a3b8",
    fontSize: 12,
    marginTop: 2,
  },
  liveWrap: {
    flexDirection: "row",
    alignItems: "center",
    backgroundColor: "#101b2d",
    borderRadius: 999,
    paddingHorizontal: 10,
    paddingVertical: 6,
  },
  liveDot: {
    width: 8,
    height: 8,
    borderRadius: 99,
    marginRight: 6,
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
  heroLabel: {
    color: "#ffffff",
    fontSize: 15,
    fontWeight: "800",
    marginBottom: 2,
  },
  heroPrice: {
    fontSize: 26,
    fontWeight: "800",
    marginTop: 8,
  },
  heroHint: {
    color: "#7c8aa5",
    fontSize: 11,
    marginTop: 8,
  },
  changeBadge: {
    alignSelf: "flex-start",
    borderRadius: 999,
    paddingHorizontal: 10,
    paddingVertical: 6,
    marginTop: 9,
  },
  changeBadgeText: {
    fontSize: 12,
    fontWeight: "800",
  },
  row: {
    flexDirection: "row",
    marginBottom: 12,
  },
  wrapRow: {
    flexDirection: "row",
    flexWrap: "wrap",
    justifyContent: "space-between",
  },
  wrapCard: {
    width: "48.6%",
    backgroundColor: "#0d1728",
    borderRadius: 15,
    padding: 12,
    borderWidth: 1,
    borderColor: "#182338",
    marginBottom: 10,
  },
  twoCardRow: {
    flexDirection: "row",
    marginBottom: 10,
  },
  smallCard: {
    flex: 1,
    backgroundColor: "#0d1728",
    borderRadius: 15,
    padding: 12,
    borderWidth: 1,
    borderColor: "#182338",
  },
  signalCard: {
    flex: 1,
    backgroundColor: "#0b1524",
    borderRadius: 15,
    padding: 12,
    borderWidth: 1,
    borderColor: "#182338",
  },
  signalWideCard: {
    backgroundColor: "#0b1524",
    borderRadius: 15,
    padding: 12,
    borderWidth: 1,
    borderColor: "#182338",
    marginBottom: 12,
  },
  cardGap: {
    marginRight: 8,
  },
  sectionTitle: {
    color: "#ffffff",
    fontSize: 18,
    fontWeight: "800",
    marginBottom: 10,
    marginTop: 4,
  },
  smallLabel: {
    color: "#ffffff",
    fontSize: 13,
    lineHeight: 16,
    fontWeight: "800",
    marginBottom: 8,
  },
  helpTextMini: {
    color: "#94a3b8",
    fontSize: 10,
    lineHeight: 15,
  },
  card: {
    backgroundColor: "#0d1728",
    borderRadius: 15,
    padding: 13,
    marginBottom: 12,
    borderWidth: 1,
    borderColor: "#182338",
  },
  cardTitle: {
    color: "#ffffff",
    fontSize: 16,
    fontWeight: "800",
    marginBottom: 8,
  },
  sectionMiniTitle: {
    color: "#ffffff",
    fontSize: 12,
    fontWeight: "800",
    marginBottom: 8,
  },
  helpTextBlock: {
    color: "#7c8aa5",
    fontSize: 11,
    lineHeight: 16,
    marginBottom: 8,
  },
  zoneBadge: {
    alignSelf: "flex-start",
    borderRadius: 999,
    paddingHorizontal: 12,
    paddingVertical: 6,
    marginBottom: 10,
  },
  zoneBadgeWide: {
    alignSelf: "flex-start",
    borderRadius: 999,
    paddingHorizontal: 12,
    paddingVertical: 6,
    marginBottom: 10,
    maxWidth: 136,
  },
  zoneBadgeWrapped: {
    alignSelf: "flex-start",
    borderRadius: 999,
    paddingHorizontal: 14,
    paddingVertical: 8,
    marginBottom: 10,
    width: 122,
    minHeight: 64,
    justifyContent: "center",
    alignItems: "center",
  },
  zoneBadgeText: {
    fontSize: 10,
    fontWeight: "800",
    textAlign: "center",
    includeFontPadding: false,
  },
  zoneBadgeTextWide: {
    fontSize: 10,
    lineHeight: 13,
    fontWeight: "800",
    textAlign: "center",
    includeFontPadding: false,
  },
  metricRow: {
    flexDirection: "row",
    justifyContent: "space-between",
    alignItems: "flex-start",
  },
  metricRowInline: {
    flexDirection: "row",
    justifyContent: "space-between",
    alignItems: "center",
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
  },
  metricSub: {
    color: "#94a3b8",
    fontSize: 10,
    lineHeight: 15,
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
  },
  whyLabel: {
    color: "#ffffff",
    fontSize: 10,
    fontWeight: "800",
    textTransform: "uppercase",
    letterSpacing: 0.4,
    marginBottom: 4,
  },
  whyTextBlock: {
    color: "#94a3b8",
    fontSize: 10,
    lineHeight: 15,
    marginBottom: 10,
  },
  performanceGrid: {
    flexDirection: "row",
    flexWrap: "wrap",
    justifyContent: "space-between",
  },
  performanceCard: {
    width: "48%",
    backgroundColor: "#0b1524",
    borderRadius: 12,
    paddingVertical: 10,
    paddingHorizontal: 8,
    marginBottom: 8,
    borderWidth: 1,
    borderColor: "#182338",
  },
  performanceLabel: {
    color: "#94a3b8",
    fontSize: 10,
    marginBottom: 6,
  },
  performanceValue: {
    fontSize: 13,
    fontWeight: "800",
    marginBottom: 4,
  },
  performanceSub: {
    color: "#94a3b8",
    fontSize: 10,
    lineHeight: 14,
  },
  signalValueText: {
    color: "#d7dfed",
    fontSize: 13,
    lineHeight: 19,
    fontWeight: "800",
    marginBottom: 10,
  },
  signalWideValue: {
    color: "#d7dfed",
    fontSize: 13,
    lineHeight: 19,
    fontWeight: "800",
    marginBottom: 8,
  },
});