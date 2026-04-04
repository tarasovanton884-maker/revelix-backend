import React, { useEffect, useState } from "react";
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

type MarketData = {
  price: number;
  change24h: number;
  yearlyHigh: number;
  yearlyLow: number;
  ath: number;
  drawdown: number;
  ma200w: number;
  deepValueUpper: number;
  accumulationUpper: number;
  fairValueUpper: number;
  premiumUpper: number;
  safeZoneUpper: number;
  strongValueUpper: number;
  deepValueBuyUpper: number;
  extremeValueUpper: number;
  panicValueUpper: number;
  perf24h: number;
  perf7d: number;
  perf30d: number;
  perf90d: number;
  perf180d: number;
  perf1y: number;
  range24hLow: number;
  range24hHigh: number;
  range7dLow: number;
  range7dHigh: number;
  range30dLow: number;
  range30dHigh: number;
  range90dLow: number;
  range90dHigh: number;
  range180dLow: number;
  range180dHigh: number;
  range1yLow: number;
  range1yHigh: number;
};

type PerformancePoint = {
  label: string;
  value: number;
  low: number;
  high: number;
};

type CyclePhaseResult = {
  phase: string;
  confidence: string;
  desc: string;
  scoreGap: number;
};

type RecoveryStatusResult = {
  label: string;
  note: string;
};

type ScenarioResult = {
  baseProbability: string;
  baseScenario: string;
  altProbability: string;
  altScenario: string;
  riskTrigger: string;
  recoveryTrigger: string;
};

type InvestorStanceResult = {
  headline: string;
  aggression: string;
  deployment: string;
  strategy: string;
  riskApproach: string;
  note: string;
};

type ReasoningRow = {
  label: string;
  value: string;
  color?: string;
};

type SignalInterpretationResult = {
  title: string;
  body: string;
};

function average(values: number[]): number {
  const valid = values.filter((v) => Number.isFinite(v) && v > 0);
  if (!valid.length) return 0;
  return valid.reduce((sum, v) => sum + v, 0) / valid.length;
}

function getPercentile(sortedValues: number[], percentile: number): number {
  if (!sortedValues.length) return 0;

  const index = (sortedValues.length - 1) * percentile;
  const lower = Math.floor(index);
  const upper = Math.ceil(index);

  if (lower === upper) return sortedValues[lower];

  const weight = index - lower;
  return sortedValues[lower] * (1 - weight) + sortedValues[upper] * weight;
}

function getCloseAtOffset(closes: number[], offsetFromEnd: number): number {
  if (closes.length <= offsetFromEnd) return 0;
  return closes[closes.length - 1 - offsetFromEnd];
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

async function getMarketData(): Promise<MarketData> {
  const res = await fetch(`${BACKEND_URL}/api/market-advanced`);

  if (!res.ok) {
    throw new Error("Market backend failed");
  }

  const data = await res.json();

  return data;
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

function getBadgeColor(label: string): string {
  if (
    label === "Macro Bottom" ||
    label === "Deep Value Zone" ||
    label === "Accumulation Zone" ||
    label === "High" ||
    label === "Strong Recovery" ||
    label === "Improving" ||
    label === "Aggressive Accumulation" ||
    label === "Selective Accumulation" ||
    label === "Early Expansion Positioning" ||
    label === "Established Bottom" ||
    label === "Late Capitulation" ||
    label === "Safe Accumulation" ||
    label === "Strong Value"
  ) {
    return "#00d09c";
  }

  if (
    label === "Peak" ||
    label === "Premium Zone" ||
    label === "Overheated Zone" ||
    label === "Reduce Risk" ||
    label === "No Recovery" ||
    label === "Distribution" ||
    label === "Extreme Value" ||
    label === "Panic Value"
  ) {
    return "#ff5c5c";
  }

  return "#f5b942";
}

function getCurrentZone(
  price: number,
  deepValueUpper: number,
  accumulationUpper: number,
  fairValueUpper: number,
  premiumUpper: number
): string {
  if (price <= deepValueUpper) return "Deep Value Zone";
  if (price <= accumulationUpper) return "Accumulation Zone";
  if (price <= fairValueUpper) return "Fair Value Zone";
  if (price <= premiumUpper) return "Premium Zone";
  return "Overheated Zone";
}

function getValueContext(currentZone: string): { label: string; color: string } {
  if (currentZone === "Deep Value Zone" || currentZone === "Accumulation Zone") {
    return { label: "Value-Rich", color: "#00d09c" };
  }
  if (currentZone === "Premium Zone" || currentZone === "Overheated Zone") {
    return { label: "Expensive", color: "#ff5c5c" };
  }
  return { label: "Neutral", color: "#f5b942" };
}

function getCyclePhase(
  price: number,
  yearlyHigh: number,
  yearlyLow: number,
  ath: number,
  drawdown: number,
  ma200w: number,
  currentZone: string,
  perf30d: number,
  perf90d: number
): CyclePhaseResult {
  const range = Math.max(1, yearlyHigh - yearlyLow);
  const position = (price - yearlyLow) / range;
  const distanceFromHighPct =
    yearlyHigh > 0 ? ((yearlyHigh - price) / yearlyHigh) * 100 : 0;
  const maDiffPct = ma200w > 0 ? ((price - ma200w) / ma200w) * 100 : 0;
  const athDrawdownAbs = Math.abs(drawdown);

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
      desc: "The model suggests BTC may be in a deeper corrective leg after consolidation, where downside pressure can still dominate before a full bottom is formed.",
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

  let confidence = "Low";
  if (gap >= 3.2) confidence = "High";
  else if (gap >= 1.5) confidence = "Medium";

  return {
    phase: best.phase,
    confidence,
    desc: best.desc,
    scoreGap: gap,
  };
}

function getRecoveryStatus(
  price: number,
  ma200w: number,
  perf30d: number,
  perf90d: number
): RecoveryStatusResult {
  const maDiff = ma200w > 0 ? ((price - ma200w) / ma200w) * 100 : 0;

  if (perf30d <= -3 && perf90d <= 0) {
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

function getPhaseStage(
  phase: string,
  drawdown: number,
  price: number,
  yearlyHigh: number,
  ma200w: number,
  perf30d: number,
  perf90d: number
): string {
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
    if (perf30d < -10 && fromHigh > 0.35) {
      return "Late Capitulation";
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

function getPhaseReasoning(
  price: number,
  yearlyHigh: number,
  ma200w: number,
  currentZone: string,
  perf30d: number,
  perf90d: number,
  yearlyLow: number,
  drawdown: number
): ReasoningRow[] {
  const fromHighPct =
    yearlyHigh > 0 ? ((yearlyHigh - price) / yearlyHigh) * 100 : 0;
  const maRatio = ma200w > 0 ? ((price - ma200w) / ma200w) * 100 : 0;
  const range = Math.max(1, yearlyHigh - yearlyLow);
  const rangePosition = ((price - yearlyLow) / range) * 100;
  const valueContext = getValueContext(currentZone);

  return [
    {
      label: "Drawdown From ATH",
      value: formatPercent(drawdown),
      color: drawdown <= -60 ? "#ff5c5c" : drawdown <= -35 ? "#f5b942" : "#00d09c",
    },
    {
      label: "Range Position",
      value: `${clamp(rangePosition, 0, 100).toFixed(1)}%`,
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

function getPhasePath(phase: string): {
  previous: string;
  current: string;
  next: string;
} {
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

function getScenarioEngine(
  phase: string,
  currentZone: string,
  price: number,
  ma200w: number,
  safeZoneUpper: number,
  strongValueUpper: number
): ScenarioResult {
  const riskLevelPrice = Math.min(ma200w * 0.98, safeZoneUpper * 0.99);
  const recoveryTriggerPrice = ma200w > 0 ? ma200w * 1.08 : price * 1.05;

  if (phase === "Second Sell-Off") {
    return {
      baseProbability: "55%",
      baseScenario:
        "BTC may still move lower or remain unstable before a more durable macro bottom and recovery attempt can develop.",
      altProbability: "30%",
      altScenario:
        "Selling pressure may fade earlier than expected, allowing the market to transition into accumulation sooner.",
      riskTrigger: `Below ${formatMoney(strongValueUpper)}`,
      recoveryTrigger: `Back above ${formatMoney(recoveryTriggerPrice)}`,
    };
  }

  if (phase === "Macro Bottom") {
    return {
      baseProbability: "60%",
      baseScenario:
        "BTC may spend time building a macro bottom through accumulation before a new expansion phase starts.",
      altProbability: "25%",
      altScenario:
        "Instead of immediate recovery, BTC may remain range-bound for longer while bottom-building continues.",
      riskTrigger: `Clean loss of ${formatMoney(riskLevelPrice)}`,
      recoveryTrigger: `Sustained strength above ${formatMoney(recoveryTriggerPrice)}`,
    };
  }

  if (phase === "Peak") {
    return {
      baseProbability: "58%",
      baseScenario:
        "BTC is more vulnerable to distribution and a broader corrective phase than to easy continuation from here.",
      altProbability: "27%",
      altScenario:
        "Momentum may stay stronger for longer before the larger correction begins.",
      riskTrigger: "Failed upside continuation",
      recoveryTrigger: `Hold above ${formatMoney(recoveryTriggerPrice)}`,
    };
  }

  if (phase === "Consolidation") {
    return {
      baseProbability: "50%",
      baseScenario:
        "BTC is likely building a transition range before choosing either renewed weakness or more constructive recovery.",
      altProbability: "30%",
      altScenario:
        currentZone === "Accumulation Zone"
          ? "If support continues to hold, consolidation may resolve into re-accumulation."
          : "If buyers strengthen, consolidation may resolve upward rather than into another sell-off leg.",
      riskTrigger: `Break below ${formatMoney(riskLevelPrice)}`,
      recoveryTrigger: `Break above ${formatMoney(recoveryTriggerPrice)}`,
    };
  }

  return {
    baseProbability: "48%",
    baseScenario:
      "BTC remains vulnerable to further correction before a clearer consolidation phase can stabilize the structure.",
    altProbability: "32%",
    altScenario:
      "If downside momentum fades, the market may transition sideways before a stronger bottoming attempt develops.",
    riskTrigger: `Below ${formatMoney(riskLevelPrice)}`,
    recoveryTrigger: `Back above ${formatMoney(recoveryTriggerPrice)}`,
  };
}

function getInvestorStance(
  phase: string,
  currentZone: string,
  recoveryLabel: string,
  perf30d: number
): InvestorStanceResult {
  if (phase === "Macro Bottom") {
    return {
      headline:
        recoveryLabel === "Strong Recovery"
          ? "Early Expansion Positioning"
          : "Aggressive Accumulation",
      aggression: recoveryLabel === "Strong Recovery" ? "High" : "Moderate",
      deployment: "Gradual but active",
      strategy: "Scale into strength selectively",
      riskApproach: "Controlled",
      note:
        "Investors typically increase exposure as structure stabilizes near macro value, but still avoid chasing blindly.",
    };
  }

  if (phase === "Second Sell-Off") {
    return {
      headline: "Selective Accumulation",
      aggression: perf30d < -5 ? "Very Low" : "Low",
      deployment: "Highly selective",
      strategy: "Wait for stabilization",
      riskApproach: "Strict discipline",
      note:
        "This phase often traps early buyers, so selective entries and patience matter more than aggression.",
    };
  }

  if (phase === "Peak") {
    return {
      headline: "Reduce Risk",
      aggression: "Low",
      deployment: "Defensive",
      strategy: "Protect capital",
      riskApproach: "Reduce exposure",
      note:
        "Asymmetry weakens near peaks, so capital protection often matters more than forcing new upside entries.",
    };
  }

  if (phase === "Consolidation") {
    return {
      headline: recoveryLabel === "Improving" ? "Early Positioning" : "Wait & Observe",
      aggression: "Low–Moderate",
      deployment: currentZone === "Accumulation Zone" ? "Selective" : "Patient",
      strategy: "Wait for directional confirmation",
      riskApproach: "Flexible",
      note:
        "Markets often fake direction during consolidation, so patient positioning usually beats emotional conviction.",
    };
  }

  return {
    headline: "Measured Caution",
    aggression: "Low",
    deployment: "Selective",
    strategy: "Avoid forced entries",
    riskApproach: "Balanced",
    note:
      "Early post-peak structures still require patience because the market can remain vulnerable before deeper value is reached.",
  };
}

function getIntelligenceLink(phase: string, currentZone: string): string[] {
  if (
    phase === "Macro Bottom" ||
    currentZone === "Deep Value Zone" ||
    currentZone === "Accumulation Zone"
  ) {
    return [
      "Confirm that Risk Level remains constructive.",
      "Check whether Investor Attractiveness stays strong.",
      "Watch if Investor Bias starts leaning toward accumulation.",
    ];
  }

  if (
    phase === "Peak" ||
    currentZone === "Premium Zone" ||
    currentZone === "Overheated Zone"
  ) {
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

function getSignalInterpretation(
  phase: string,
  recoveryLabel: string,
  currentZone: string
): SignalInterpretationResult {
  if (phase === "Macro Bottom") {
    return {
      title: "How to read this signal",
      body:
        "The model currently leans toward a macro bottoming environment. This does not mean BTC cannot move lower from here. It means the current mix of drawdown, long-term value, structure, and positioning suggests the market is entering an area where macro bottoms tend to form.",
    };
  }

  if (phase === "Second Sell-Off") {
    return {
      title: "How to read this signal",
      body:
        "The model currently leans toward a second sell-off phase. This does not mean the decline must continue immediately, but it suggests downside pressure still looks more relevant than a confirmed macro bottom or recovery.",
    };
  }

  if (phase === "Peak") {
    return {
      title: "How to read this signal",
      body:
        "The model currently leans toward a peak or late-cycle environment. This does not mean BTC cannot go higher, but it suggests upside asymmetry is weakening while distribution risk becomes more important.",
    };
  }

  if (phase === "Consolidation") {
    return {
      title: "How to read this signal",
      body:
        "The model currently leans toward consolidation. This does not mean the market has chosen direction yet. It means current conditions are mixed and the structure still needs stronger confirmation.",
    };
  }

  return {
    title: "How to read this signal",
    body:
      recoveryLabel === "Improving" || recoveryLabel === "Strong Recovery"
        ? "The model currently sees early improvement developing after deeper weakness. This does not mean a new expansion is already confirmed, but it does mean the balance of evidence is improving."
        : `The model currently reads the market as ${currentZone.toLowerCase()} with mixed follow-through. This does not mean the current view cannot change quickly if momentum or structure shifts.`,
  };
}

function getInvestorValueColor(headline: string, field: string, value: string): string {
  const lowerValue = value.toLowerCase();
  const lowerHeadline = headline.toLowerCase();

  if (
    lowerHeadline.includes("aggressive") ||
    lowerHeadline.includes("expansion") ||
    lowerValue.includes("high") ||
    lowerValue.includes("constructive")
  ) {
    return "#00d09c";
  }

  if (
    lowerHeadline.includes("reduce risk") ||
    lowerValue.includes("defensive") ||
    lowerValue.includes("strict") ||
    lowerValue.includes("low")
  ) {
    return field === "Aggression" ? "#ff5c5c" : "#f5b942";
  }

  if (
    lowerHeadline.includes("wait") ||
    lowerValue.includes("patient") ||
    lowerValue.includes("flexible")
  ) {
    return "#f5b942";
  }

  return "#ffffff";
}

export default function MarketScreen() {
  // PREMIUM ACCESS TOGGLE: change false -> true for local premium testing
  const hasPremiumAccess = true;
  const [data, setData] = useState<MarketData | null>(null);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState("");
  const [lastUpdated, setLastUpdated] = useState<Date | null>(null);
  const [liveOn, setLiveOn] = useState(true);

  const loadData = async (): Promise<void> => {
    try {
      setError("");
      const result = await getMarketData();
      setData(result);
      setLastUpdated(new Date());
    } catch (err) {
      console.log("Market screen error:", err);
      setError("Failed to load live Binance market data");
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

  if (loading && !data) {
    return (
      <SafeAreaView style={styles.safeArea} edges={["top"]}>
        <View style={styles.loadingWrap}>
          <Text style={styles.loadingTitle}>Market</Text>
          <Text style={styles.loadingText}>Loading Bitcoin market view...</Text>
        </View>
      </SafeAreaView>
    );
  }

  if (error && !data) {
    return (
      <SafeAreaView style={styles.safeArea} edges={["top"]}>
        <View style={styles.loadingWrap}>
          <Text style={styles.loadingTitle}>Market</Text>
          <Text style={[styles.loadingText, { color: "#ff5c5c" }]}>{error}</Text>
        </View>
      </SafeAreaView>
    );
  }

  const price = data?.price ?? 0;
  const change24h = data?.change24h ?? 0;
  const yearlyHigh = data?.yearlyHigh ?? 0;
  const yearlyLow = data?.yearlyLow ?? 0;
  const ath = data?.ath ?? 0;
  const drawdown = data?.drawdown ?? 0;
  const ma200w = data?.ma200w ?? 0;
  const deepValueUpper = data?.deepValueUpper ?? 0;
  const accumulationUpper = data?.accumulationUpper ?? 0;
  const fairValueUpper = data?.fairValueUpper ?? 0;
  const premiumUpper = data?.premiumUpper ?? 0;
  const safeZoneUpper = data?.safeZoneUpper ?? 0;
  const strongValueUpper = data?.strongValueUpper ?? 0;
  const deepValueBuyUpper = data?.deepValueBuyUpper ?? 0;
  const extremeValueUpper = data?.extremeValueUpper ?? 0;
  const panicValueUpper = data?.panicValueUpper ?? 0;
  const perf24h = data?.perf24h ?? 0;
  const perf7d = data?.perf7d ?? 0;
  const perf30d = data?.perf30d ?? 0;
  const perf90d = data?.perf90d ?? 0;
  const perf180d = data?.perf180d ?? 0;
  const perf1y = data?.perf1y ?? 0;

  const performanceData: PerformancePoint[] = [
    {
      label: "24H",
      value: perf24h,
      low: data?.range24hLow ?? 0,
      high: data?.range24hHigh ?? 0,
    },
    {
      label: "7D",
      value: perf7d,
      low: data?.range7dLow ?? 0,
      high: data?.range7dHigh ?? 0,
    },
    {
      label: "30D",
      value: perf30d,
      low: data?.range30dLow ?? 0,
      high: data?.range30dHigh ?? 0,
    },
    {
      label: "90D",
      value: perf90d,
      low: data?.range90dLow ?? 0,
      high: data?.range90dHigh ?? 0,
    },
    {
      label: "180D",
      value: perf180d,
      low: data?.range180dLow ?? 0,
      high: data?.range180dHigh ?? 0,
    },
    {
      label: "1Y",
      value: perf1y,
      low: data?.range1yLow ?? 0,
      high: data?.range1yHigh ?? 0,
    },
  ];

  const currentZone = getCurrentZone(
    price,
    deepValueUpper,
    accumulationUpper,
    fairValueUpper,
    premiumUpper
  );

  const cyclePhase = getCyclePhase(
    price,
    yearlyHigh,
    yearlyLow,
    ath,
    drawdown,
    ma200w,
    currentZone,
    perf30d,
    perf90d
  );

  const recoveryStatus = getRecoveryStatus(price, ma200w, perf30d, perf90d);

  const phaseStage = getPhaseStage(
    cyclePhase.phase,
    drawdown,
    price,
    yearlyHigh,
    ma200w,
    perf30d,
    perf90d
  );

  const phaseReasoning = getPhaseReasoning(
    price,
    yearlyHigh,
    ma200w,
    currentZone,
    perf30d,
    perf90d,
    yearlyLow,
    drawdown
  );

  const phasePath = getPhasePath(cyclePhase.phase);
  const scenario = getScenarioEngine(
    cyclePhase.phase,
    currentZone,
    price,
    ma200w,
    safeZoneUpper,
    strongValueUpper
  );

  const stance = getInvestorStance(
    cyclePhase.phase,
    currentZone,
    recoveryStatus.label,
    perf30d
  );

  const intelligenceLink = getIntelligenceLink(cyclePhase.phase, currentZone);

  const signalInterpretation = getSignalInterpretation(
    cyclePhase.phase,
    recoveryStatus.label,
    currentZone
  );

  const cycleMapPhases = [
    "Peak",
    "First Sell-Off",
    "Consolidation",
    "Second Sell-Off",
    "Macro Bottom",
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
            <Text style={styles.brand}>Market</Text>
            <Text style={styles.headerSub}>Bitcoin Macro Cycle View</Text>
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
          <Text style={styles.heroLabel}>Bitcoin Market Snapshot</Text>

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
          <Text style={styles.cardTitle}>Multi-Timeframe Performance</Text>
          <Text style={styles.helpTextBlock}>
            Fast macro view of BTC performance plus low/high ranges across key investor horizons.
          </Text>

          <View style={styles.performanceGrid}>
            {performanceData.map((item) => (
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
                <Text style={styles.performanceSub}>Low: {formatMoney(item.low)}</Text>
                <Text style={styles.performanceSub}>High: {formatMoney(item.high)}</Text>
              </View>
            ))}
          </View>

          <View style={styles.metricDivider} />

          <Text style={styles.whyLabel}>Why this matters</Text>
          <Text style={styles.whyTextBlock}>
            This helps investors see whether a move is only short-term noise or part of a broader trend across multiple horizons.
          </Text>

          <Text style={styles.whyLabel}>How investors read this</Text>
          <Text style={styles.whyTextBlock}>
            Strong long-term performance with short-term weakness often points to correction behavior, while weakness across most horizons usually points to broader pressure.
          </Text>
        </View>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Cycle Map</Text>
          <Text style={styles.helpTextBlock}>
            This is the core market-cycle route the model uses to frame macro behavior.
          </Text>

          <View style={styles.cycleMapWrap}>
            {cycleMapPhases.map((phase) => {
              const active = phase === cyclePhase.phase;
              return (
                <View
                  key={phase}
                  style={[
                    styles.cycleStep,
                    active
                      ? {
                          borderColor: getBadgeColor(phase),
                          backgroundColor: `${getBadgeColor(phase)}22`,
                        }
                      : null,
                  ]}
                >
                  <Text
                    style={[
                      styles.cycleStepText,
                      active ? { color: getBadgeColor(phase) } : null,
                    ]}
                  >
                    {phase}
                  </Text>
                </View>
              );
            })}
          </View>

          <View style={styles.metricDivider} />

          <Text style={styles.whyLabel}>Why this matters</Text>
          <Text style={styles.whyTextBlock}>
            A cycle map helps investors understand where the market sits in the broader journey, not just what price is doing today.
          </Text>

          <Text style={styles.whyLabel}>How investors read this</Text>
          <Text style={styles.whyTextBlock}>
            Investors usually increase interest closer to macro bottom phases and reduce aggression near peak conditions.
          </Text>
        </View>

        <View style={styles.row}>
          <View style={[styles.smallCard, styles.cardGap]}>
            <Text style={styles.smallLabel}>Current Phase</Text>
            <View
              style={[
                styles.zoneBadge,
                { backgroundColor: `${getBadgeColor(cyclePhase.phase)}22` },
              ]}
            >
              <Text
                style={[
                  styles.zoneBadgeText,
                  { color: getBadgeColor(cyclePhase.phase) },
                ]}
              >
                {cyclePhase.phase}
              </Text>
            </View>
            <Text style={styles.helpTextMini}>
              Current model view of the broader BTC cycle.
            </Text>
          </View>

          <View style={[styles.smallCard, styles.cardGap]}>
            <Text style={styles.smallLabel}>Phase Confidence</Text>
            <View
              style={[
                styles.zoneBadge,
                { backgroundColor: `${getBadgeColor(cyclePhase.confidence)}22` },
              ]}
            >
              <Text
                style={[
                  styles.zoneBadgeText,
                  { color: getBadgeColor(cyclePhase.confidence) },
                ]}
              >
                {cyclePhase.confidence}
              </Text>
            </View>
            <Text style={styles.helpTextMini}>
              Confidence rises when multiple structural inputs align.
            </Text>
          </View>

          <View style={styles.smallCard}>
            <Text style={styles.smallLabel}>Recovery Status</Text>
            <View
              style={[
                styles.zoneBadge,
                { backgroundColor: `${getBadgeColor(recoveryStatus.label)}22` },
              ]}
            >
              <Text
                style={[
                  styles.zoneBadgeText,
                  { color: getBadgeColor(recoveryStatus.label) },
                ]}
              >
                {recoveryStatus.label}
              </Text>
            </View>
            <Text style={styles.helpTextMini}>
              Separate from cycle phase — shows improvement quality.
            </Text>
          </View>
        </View>

        <View style={styles.row}>
          <View style={[styles.smallCard, styles.cardGap]}>
            <Text style={styles.smallLabel}>Phase Stage</Text>
            <View
              style={[
                styles.zoneBadge,
                { backgroundColor: `${getBadgeColor(phaseStage)}22` },
              ]}
            >
              <Text
                style={[
                  styles.zoneBadgeText,
                  { color: getBadgeColor(phaseStage) },
                ]}
              >
                {phaseStage}
              </Text>
            </View>
            <Text style={styles.helpTextMini}>
              Shows where the market sits inside the current phase.
            </Text>
          </View>

          <View style={styles.smallCard}>
            <Text style={styles.smallLabel}>Phase Score Gap</Text>
            <View style={[styles.zoneBadge, { backgroundColor: "rgba(245,185,66,0.14)" }]}>
              <Text style={[styles.zoneBadgeText, { color: "#f5b942" }]}>
                {cyclePhase.scoreGap.toFixed(2)}
              </Text>
            </View>
            <Text style={styles.helpTextMini}>
              Larger gap means the winning phase is more clearly ahead of the next candidate.
            </Text>
          </View>
        </View>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Current Phase Note</Text>
          <Text style={styles.helpTextBlock}>
            The model suggests the current market phase based on drawdown, range position, 200W deviation, value context and multi-horizon momentum.
          </Text>

          <Text style={styles.insightText}>{cyclePhase.desc}</Text>

          <View style={styles.metricDivider} />

          <Text style={styles.metricLabelStrong}>Recovery Note</Text>
          <Text style={styles.insightText}>{recoveryStatus.note}</Text>

          <View style={styles.metricDivider} />

          <Text style={styles.metricLabelStrong}>{signalInterpretation.title}</Text>
          <Text style={styles.insightText}>{signalInterpretation.body}</Text>

          <View style={styles.metricDivider} />

          <Text style={styles.whyLabel}>Why this matters</Text>
          <Text style={styles.whyTextBlock}>
            Knowing the likely phase helps investors understand whether the market is peaking, correcting, stabilizing, or bottoming.
          </Text>

          <Text style={styles.whyLabel}>How investors read this</Text>
          <Text style={styles.whyTextBlock}>
            Recovery status and phase stage do not replace the core phase — they explain how mature or fragile that phase currently is.
          </Text>
        </View>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Phase Reasoning</Text>
          <Text style={styles.helpTextBlock}>
            Short live data points that explain why the model currently leans toward this phase.
          </Text>

          {phaseReasoning.map((row, index) => (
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

              {index !== phaseReasoning.length - 1 ? (
                <View style={styles.metricDivider} />
              ) : null}
            </View>
          ))}

          <View style={styles.metricDivider} />

          <Text style={styles.whyLabel}>Why this matters</Text>
          <Text style={styles.whyTextBlock}>
            This turns the phase call into an explainable model view instead of a black-box label.
          </Text>
        </View>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Phase Path</Text>
          <Text style={styles.helpTextBlock}>
            Shows the likely previous phase, current phase, and the next stage the market may move toward.
          </Text>

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Previous Phase</Text>
            <Text
              style={[
                styles.metricValue,
                { color: getBadgeColor(phasePath.previous) },
              ]}
            >
              {phasePath.previous}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Current Phase</Text>
            <Text
              style={[
                styles.metricValue,
                { color: getBadgeColor(phasePath.current) },
              ]}
            >
              {phasePath.current}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Next Likely Stage</Text>
            <Text
              style={[
                styles.metricValue,
                { color: getBadgeColor(phasePath.next) },
              ]}
            >
              {phasePath.next}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <Text style={styles.whyLabel}>Why this matters</Text>
          <Text style={styles.whyTextBlock}>
            Investors need to see the market as a process, not as one isolated point in time.
          </Text>
        </View>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Macro Buy Zones</Text>
          <Text style={styles.helpTextBlock}>
            Long-term buying zones derived from structural value, 200W positioning, higher-timeframe compression and extreme drawdown layers.
          </Text>

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Safe Accumulation</Text>
            <Text style={[styles.metricValue, { color: "#00d09c" }]}>
              Below {formatMoney(safeZoneUpper)}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Strong Value</Text>
            <Text style={[styles.metricValue, { color: "#f5b942" }]}>
              Below {formatMoney(strongValueUpper)}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Deep Value</Text>
            <Text style={[styles.metricValue, { color: "#ff5c5c" }]}>
              Below {formatMoney(deepValueBuyUpper)}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Extreme Value</Text>
            <Text style={[styles.metricValue, { color: "#ff7a7a" }]}>
              Below {formatMoney(extremeValueUpper)}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Panic Value</Text>
            <Text style={[styles.metricValue, { color: "#ffb4b4" }]}>
              Below {formatMoney(panicValueUpper)}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <Text style={styles.whyLabel}>Why this matters</Text>
          <Text style={styles.whyTextBlock}>
            These zones help investors identify where long-term asymmetry improves, from normal value conditions to extreme capitulation territory.
          </Text>

          <Text style={styles.whyLabel}>How investors read this</Text>
          <Text style={styles.whyTextBlock}>
            Safe and Strong zones reflect structural value. Deep, Extreme and Panic zones represent progressively harsher stress conditions, where long-term opportunity may improve but volatility and downside risk can still remain high.
          </Text>
        </View>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Scenario Engine</Text>
          <Text style={styles.helpTextBlock}>
            Converts the current phase into a base case, alternative case, risk trigger and recovery trigger.
          </Text>

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Base Case</Text>
            <Text style={[styles.metricValueWide, { color: "#d7dfed" }]}>
              <Text style={{ color: "#00d09c", fontWeight: "800" }}>
                {scenario.baseProbability}
              </Text>
              {" · "}
              {scenario.baseScenario}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Alternative Case</Text>
            <Text style={[styles.metricValueWide, { color: "#d7dfed" }]}>
              <Text style={{ color: "#f5b942", fontWeight: "800" }}>
                {scenario.altProbability}
              </Text>
              {" · "}
              {scenario.altScenario}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Risk Trigger</Text>
            <Text style={[styles.metricValueWide, { color: "#ff5c5c" }]}>
              {scenario.riskTrigger}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Recovery Trigger</Text>
            <Text style={[styles.metricValueWide, { color: "#00d09c" }]}>
              {scenario.recoveryTrigger}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <Text style={styles.whyLabel}>Why this matters</Text>
          <Text style={styles.whyTextBlock}>
            Strong investors think in scenarios and probabilities, not in one guaranteed outcome.
          </Text>

          <Text style={styles.whyLabel}>How investors read this</Text>
          <Text style={styles.whyTextBlock}>
            The base case is the higher-probability path, while triggers define what would weaken or improve that view.
          </Text>
        </View>

        <PremiumGate
          hasAccess={hasPremiumAccess}
          title="Unlock Pro Market Read"
          subtitle="See how the current market phase should translate into actual investor behavior."
          bullets={[
            "Investor stance under the current phase",
            "How aggressive or patient to be",
            "Capital deployment guidance",
            "Risk approach for this market regime",
          ]}
        >
          <View style={styles.card}>
            <Text style={styles.cardTitle}>Investor Stance</Text>
            <Text style={styles.helpTextBlock}>
              A practical investor-style reading of how capital is usually managed in this phase.
            </Text>

            <View
              style={[
                styles.zoneBadge,
                { backgroundColor: `${getBadgeColor(stance.headline)}22` },
              ]}
            >
              <Text
                style={[
                  styles.zoneBadgeText,
                  { color: getBadgeColor(stance.headline) },
                ]}
              >
                {stance.headline}
              </Text>
            </View>

            <View style={styles.metricRow}>
              <Text style={styles.metricLabel}>Aggression</Text>
              <Text
                style={[
                  styles.metricValue,
                  { color: getInvestorValueColor(stance.headline, "Aggression", stance.aggression) },
                ]}
              >
                {stance.aggression}
              </Text>
            </View>

            <View style={styles.metricDivider} />

            <View style={styles.metricRow}>
              <Text style={styles.metricLabel}>Capital Deployment</Text>
              <Text
                style={[
                  styles.metricValue,
                  { color: getInvestorValueColor(stance.headline, "Capital Deployment", stance.deployment) },
                ]}
              >
                {stance.deployment}
              </Text>
            </View>

            <View style={styles.metricDivider} />

            <View style={styles.metricRow}>
              <Text style={styles.metricLabel}>Strategy</Text>
              <Text
                style={[
                  styles.metricValue,
                  { color: getInvestorValueColor(stance.headline, "Strategy", stance.strategy) },
                ]}
              >
                {stance.strategy}
              </Text>
            </View>

            <View style={styles.metricDivider} />

            <View style={styles.metricRow}>
              <Text style={styles.metricLabel}>Risk Approach</Text>
              <Text
                style={[
                  styles.metricValue,
                  { color: getInvestorValueColor(stance.headline, "Risk Approach", stance.riskApproach) },
                ]}
              >
                {stance.riskApproach}
              </Text>
            </View>

            <View style={styles.metricDivider} />

            <Text style={styles.insightText}>{stance.note}</Text>

            <View style={styles.metricDivider} />

            <Text style={styles.whyLabel}>Why this matters</Text>
            <Text style={styles.whyTextBlock}>
              This block translates market structure into a usable investor posture rather than just another opinion.
            </Text>

            <Text style={styles.whyLabel}>How investors read this</Text>
            <Text style={styles.whyTextBlock}>
              This is not a buy/sell command — it is a guide for how aggressively or cautiously to deploy capital in the current phase.
            </Text>
          </View>
        </PremiumGate>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Link To Intelligence</Text>
          <Text style={styles.helpTextBlock}>
            Use Intelligence to confirm whether this macro map is becoming stronger or weaker.
          </Text>

          {intelligenceLink.map((item, index) => (
            <View key={`${item}-${index}`}>
              <Text style={styles.reasonText}>• {item}</Text>
              {index !== intelligenceLink.length - 1 ? (
                <View style={styles.metricDivider} />
              ) : null}
            </View>
          ))}

          <View style={styles.metricDivider} />

          <Text style={styles.whyLabel}>Why this matters</Text>
          <Text style={styles.whyTextBlock}>
            Market gives the macro map. Intelligence confirms whether that map is improving, weakening, or staying mixed.
          </Text>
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
  smallCard: {
    flex: 1,
    backgroundColor: "#0d1728",
    borderRadius: 15,
    padding: 12,
    borderWidth: 1,
    borderColor: "#182338",
  },
  cardGap: {
    marginRight: 8,
  },
  smallLabel: {
    color: "#ffffff",
    fontSize: 14,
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
  helpTextBlock: {
    color: "#7c8aa5",
    fontSize: 11,
    lineHeight: 16,
    marginBottom: 8,
  },
  zoneBadge: {
    alignSelf: "flex-start",
    borderRadius: 999,
    paddingHorizontal: 10,
    paddingVertical: 6,
    marginBottom: 10,
  },
  zoneBadgeText: {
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
  },
  metricValueWide: {
    color: "#d7dfed",
    fontSize: 12,
    lineHeight: 18,
    textAlign: "right",
    flex: 1.5,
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
  cycleMapWrap: {
    flexDirection: "row",
    flexWrap: "wrap",
  },
  cycleStep: {
    backgroundColor: "#0b1524",
    borderWidth: 1,
    borderColor: "#182338",
    borderRadius: 999,
    paddingHorizontal: 10,
    paddingVertical: 7,
    marginRight: 6,
    marginBottom: 8,
  },
  cycleStepText: {
    color: "#94a3b8",
    fontSize: 11,
    fontWeight: "700",
  },
});