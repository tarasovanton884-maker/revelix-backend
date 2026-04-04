import React, { useEffect, useMemo, useRef, useState } from "react";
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

type IntelligenceData = {
  price: number;
  change24h: number;
  buyPressure: number;
  sellPressure: number;
  largeBuyValue: number;
  largeSellValue: number;
  whaleBuyValue: number;
  whaleSellValue: number;
  institutionalBuyValue: number;
  institutionalSellValue: number;
  yearlyHigh: number;
  yearlyLow: number;
  ma200w: number;
  deepValueUpper: number;
  accumulationUpper: number;
  fairValueUpper: number;
  premiumUpper: number;
};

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

type BinanceTrade = {
  price: string;
  qty: string;
  isBuyerMaker: boolean;
};

type BiasResult = {
  label: string;
  confidence: number;
  note: string;
};

type WhaleSignalResult = {
  label: string;
  activity: string;
  direction: string;
  confidence: string;
  flowStrength: string;
  largeFlow: string;
  whaleFlow: string;
  institutionalFlow: string;
  buyValueText: string;
  sellValueText: string;
  ratioText: string;
  note: string;
};

type AttractivenessBreakdown = {
  total: number;
  rangeScore: number;
  riskScore: number;
  structureScore: number;
  momentumScore: number;
  participationScore: number;
};

type EarlyRiskWarningResult = {
  label: string;
  strength: string;
  note: string;
};

function average(values: number[]): number {
  const valid = values.filter((value) => Number.isFinite(value) && value > 0);
  if (!valid.length) return 0;
  return valid.reduce((sum, value) => sum + value, 0) / valid.length;
}

function getPercentile(sortedValues: number[], percentile: number): number {
  if (!sortedValues.length) return 0;

  const index = (sortedValues.length - 1) * percentile;
  const lower = Math.floor(index);
  const upper = Math.ceil(index);

  if (lower === upper) {
    return sortedValues[lower];
  }

  const weight = index - lower;
  return sortedValues[lower] * (1 - weight) + sortedValues[upper] * weight;
}

async function getIntelligenceData(): Promise<IntelligenceData> {
  const response = await fetch(`${BACKEND_URL}/api/intelligence`);

  if (!response.ok) {
    throw new Error(`Intelligence backend request failed: ${response.status}`);
  }

  const data = await response.json();

  return {
    price: Number(data?.price ?? 0),
    change24h: Number(data?.change24h ?? 0),
    buyPressure: Number(data?.buyPressure ?? 0),
    sellPressure: Number(data?.sellPressure ?? 0),
    largeBuyValue: Number(data?.largeBuyValue ?? 0),
    largeSellValue: Number(data?.largeSellValue ?? 0),
    whaleBuyValue: Number(data?.whaleBuyValue ?? 0),
    whaleSellValue: Number(data?.whaleSellValue ?? 0),
    institutionalBuyValue: Number(data?.institutionalBuyValue ?? 0),
    institutionalSellValue: Number(data?.institutionalSellValue ?? 0),
    yearlyHigh: Number(data?.yearlyHigh ?? 0),
    yearlyLow: Number(data?.yearlyLow ?? 0),
    ma200w: Number(data?.ma200w ?? 0),
    deepValueUpper: Number(data?.deepValueUpper ?? 0),
    accumulationUpper: Number(data?.accumulationUpper ?? 0),
    fairValueUpper: Number(data?.fairValueUpper ?? 0),
    premiumUpper: Number(data?.premiumUpper ?? 0),
  };
}


function formatMoney(value: number): string {
  return new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "USD",
    maximumFractionDigits: value >= 1000 ? 0 : 2,
  }).format(value);
}

function formatCompactMoney(value: number): string {
  return new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "USD",
    notation: "compact",
    maximumFractionDigits: 2,
  }).format(value);
}

function formatPercent(value: number): string {
  return `${value >= 0 ? "+" : ""}${value.toFixed(2)}%`;
}

function getMarketRegime(change24h: number): string {
  if (change24h >= 4) return "Bull Expansion";
  if (change24h <= -4) return "Bear Pressure";
  return "Balanced Regime";
}

function getFlowPulse(
  buyPressure: number,
  sellPressure: number,
  change24h: number
): {
  label: string;
  color: string;
  text: string;
} {
  const total = buyPressure + sellPressure;
  const edge = total > 0 ? Math.abs(buyPressure - sellPressure) / total : 0;

  if (buyPressure > sellPressure && edge > 0.12 && change24h > 0) {
    return {
      label: "Bullish Pulse",
      color: "#00d09c",
      text: "Short-term live participation currently leans to the buy side.",
    };
  }

  if (sellPressure > buyPressure && edge > 0.12 && change24h < 0) {
    return {
      label: "Bearish Pulse",
      color: "#ff5c5c",
      text: "Short-term live participation currently leans to the sell side.",
    };
  }

  return {
    label: "Neutral Pulse",
    color: "#f5b942",
    text: "Short-term live participation is mixed right now.",
  };
}

function computeRawInvestorBias(
  buyPressure: number,
  sellPressure: number,
  largeBuyValue: number,
  largeSellValue: number,
  whaleBuyValue: number,
  whaleSellValue: number,
  change24h: number,
  price: number,
  ma200w: number
): BiasResult {
  const totalFlow = buyPressure + sellPressure;
  const totalLarge = largeBuyValue + largeSellValue;
  const totalWhale = whaleBuyValue + whaleSellValue;

  if (totalFlow <= 0) {
    return {
      label: "Neutral Bias",
      confidence: 50,
      note: "No strong recent flow edge is visible.",
    };
  }

  const flowEdge = Math.abs(buyPressure - sellPressure) / totalFlow;
  const largeEdge =
    totalLarge > 0 ? Math.abs(largeBuyValue - largeSellValue) / totalLarge : 0;
  const whaleEdge =
    totalWhale > 0 ? Math.abs(whaleBuyValue - whaleSellValue) / totalWhale : 0;

  const flowBull = buyPressure > sellPressure;
  const flowBear = sellPressure > buyPressure;
  const largeBull = largeBuyValue >= largeSellValue;
  const largeBear = largeSellValue > largeBuyValue;
  const whaleBull = whaleBuyValue >= whaleSellValue;
  const whaleBear = whaleSellValue > whaleBuyValue;

  const above200w = ma200w > 0 ? price > ma200w : false;
  const below200w = ma200w > 0 ? price < ma200w : false;

  let confidence = 50;
  confidence += Math.min(16, Math.round(flowEdge * 36));
  confidence += Math.min(14, Math.round(largeEdge * 28));
  confidence += Math.min(10, Math.round(whaleEdge * 24));

  if (flowBull && largeBull) confidence += 6;
  if (flowBear && largeBear) confidence += 6;
  if (whaleBull && flowBull) confidence += 4;
  if (whaleBear && flowBear) confidence += 4;
  if (change24h > 2 && flowBull) confidence += 3;
  if (change24h < -2 && flowBear) confidence += 3;
  if (above200w && flowBull) confidence += 2;
  if (below200w && flowBear) confidence += 2;

  confidence = Math.max(50, Math.min(95, confidence));

  if (flowBull && (largeBull || whaleBull) && flowEdge > 0.08) {
    return {
      label: "Accumulation Bias",
      confidence,
      note: "Buy-side participation currently has the stronger edge.",
    };
  }

  if (flowBear && (largeBear || whaleBear) && flowEdge > 0.08) {
    return {
      label: "Distribution Risk",
      confidence,
      note: "Sell-side participation currently has the stronger edge.",
    };
  }

  return {
    label: "Neutral Bias",
    confidence: Math.max(50, Math.min(78, Math.round(50 + flowEdge * 16))),
    note: "Participation is mixed, so no strong investor edge is confirmed.",
  };
}

function getWhaleSignal(
  largeBuyValue: number,
  largeSellValue: number,
  whaleBuyValue: number,
  whaleSellValue: number,
  institutionalBuyValue: number,
  institutionalSellValue: number
): WhaleSignalResult {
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

  const largeFlow =
    totalLarge > 0
      ? `${formatCompactMoney(totalLarge)} visible`
      : "No strong large-flow sample";

  const whaleFlow =
    totalWhale > 0
      ? `${formatCompactMoney(totalWhale)} whale prints`
      : "No clear whale prints";

  const institutionalFlow =
    totalInstitutional > 0
      ? `${formatCompactMoney(totalInstitutional)} institutional-sized prints`
      : "No visible institutional prints";

  let label = "Low Whale Activity";
  let note =
    "Large players are currently quiet in the visible short-term flow, so this block should be read as low-signal rather than bearish.";

  if (direction === "Bullish" && activity !== "Low") {
    label = "Whale Accumulation";
    note =
      "Larger visible participation currently leans to the buy side, which improves the short-term backdrop.";
  } else if (direction === "Bearish" && activity !== "Low") {
    label = "Whale Distribution";
    note =
      "Larger visible participation currently leans to the sell side, which weakens the short-term backdrop.";
  } else if (activity !== "Low") {
    label = "Balanced Whale Flow";
    note =
      "Larger visible participation is present, but there is no dominant side yet.";
  }

  const buyValueText =
    combinedBuy > 0 ? formatCompactMoney(combinedBuy) : "Low visible flow";
  const sellValueText =
    combinedSell > 0 ? formatCompactMoney(combinedSell) : "Low visible flow";

  const ratioText =
    combinedTotal > 0
      ? `${((combinedBuy / combinedTotal) * 100).toFixed(1)}% buy share`
      : "No meaningful ratio yet";

  return {
    label,
    activity,
    direction,
    confidence,
    flowStrength,
    largeFlow,
    whaleFlow,
    institutionalFlow,
    buyValueText,
    sellValueText,
    ratioText,
    note,
  };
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

function getZoneColor(label: string): string {
  const green = [
    "Accumulation Bias",
    "Deep Value Zone",
    "Accumulation Zone",
    "Whale Accumulation",
    "Accumulation Opportunity",
    "Constructive Structure",
    "Low Risk",
    "Low–Medium Risk",
    "Bullish",
    "Bullish Pulse",
    "Attractive",
    "Very Attractive",
    "Accumulation Phase",
    "Re-Accumulation",
    "Long-Term Accumulation",
    "Growth Structure",
    "Risk Stable",
    "Low",
    "Weak",
    "Quiet",
  ];

  const red = [
    "Distribution Risk",
    "Bear Pressure",
    "Whale Distribution",
    "Premium Zone",
    "Overheated Zone",
    "Late Pump Risk",
    "Elevated Risk",
    "Medium–High Risk",
    "High Risk",
    "Bearish",
    "Bearish Pulse",
    "Unattractive",
    "Distribution Phase",
    "Overextended Cycle",
    "Strong Bearish",
    "Risk Active",
    "High",
    "Very High",
    "Aggressive",
  ];

  if (green.includes(label)) return "#00d09c";
  if (red.includes(label)) return "#ff5c5c";
  return "#f5b942";
}

function getRiskState(
  currentZone: string,
  regime: string,
  whaleLabel: string,
  zoneScoreHint: number
): string {
  if (
    (currentZone === "Premium Zone" || currentZone === "Overheated Zone") &&
    (whaleLabel === "Whale Distribution" || regime === "Bull Expansion")
  ) {
    return "Late Pump Risk";
  }

  if (zoneScoreHint >= 8 && whaleLabel === "Whale Accumulation") {
    return "Accumulation Opportunity";
  }

  if (currentZone === "Premium Zone" || currentZone === "Overheated Zone") {
    return "Elevated Risk";
  }

  if (
    currentZone === "Deep Value Zone" ||
    currentZone === "Accumulation Zone"
  ) {
    return "Constructive Structure";
  }

  return "Neutral Structure";
}

function getRiskLevelDetailed(
  riskState: string,
  currentZone: string,
  stableBiasLabel: string,
  whaleLabel: string
): string {
  if (riskState === "Late Pump Risk") return "High Risk";
  if (riskState === "Elevated Risk") return "Medium–High Risk";

  if (riskState === "Neutral Structure") {
    if (stableBiasLabel === "Distribution Risk") return "Medium–High Risk";
    return "Medium Risk";
  }

  if (riskState === "Accumulation Opportunity") return "Low Risk";

  if (riskState === "Constructive Structure") {
    if (
      currentZone === "Accumulation Zone" &&
      whaleLabel !== "Whale Accumulation"
    ) {
      return "Low–Medium Risk";
    }

    return "Low Risk";
  }

  return "Medium Risk";
}

function getAttractivenessBreakdown(
  price: number,
  ma200w: number,
  riskLevel: string,
  currentZone: string,
  stableBiasLabel: string,
  whaleLabel: string
): AttractivenessBreakdown {
  let structureScore = 0;
  let riskScore = 0;
  let momentumScore = 0;
  let rangeScore = 0;
  let participationScore = 0;

  if (currentZone === "Deep Value Zone") structureScore = 4.2;
  if (currentZone === "Accumulation Zone") structureScore = 3.1;
  if (currentZone === "Fair Value Zone") structureScore = 1.8;
  if (currentZone === "Premium Zone") structureScore = 0.7;
  if (currentZone === "Overheated Zone") structureScore = 0.2;

  if (riskLevel === "Low Risk") riskScore = 2.0;
  if (riskLevel === "Low–Medium Risk") riskScore = 1.2;
  if (riskLevel === "Medium Risk") riskScore = 0.2;
  if (riskLevel === "Medium–High Risk") riskScore = -0.9;
  if (riskLevel === "High Risk") riskScore = -1.8;

  if (ma200w > 0) {
    const ratio = price / ma200w;

    if (ratio < 1.0) rangeScore = 1.8;
    else if (ratio < 1.15) rangeScore = 1.3;
    else if (ratio < 1.35) rangeScore = 0.8;
    else if (ratio < 1.6) rangeScore = 0.1;
    else rangeScore = -0.8;
  }

  if (ma200w > 0) {
    const ratio = price / ma200w;

    if (ratio > 1.9) momentumScore = -1.4;
    else if (ratio > 1.7) momentumScore = -0.8;
    else momentumScore = 0;
  }

  if (stableBiasLabel === "Accumulation Bias") participationScore += 0.4;
  if (stableBiasLabel === "Distribution Risk") participationScore -= 0.5;

  if (whaleLabel === "Whale Accumulation") participationScore += 0.3;
  if (whaleLabel === "Whale Distribution") participationScore -= 0.4;
  if (whaleLabel === "Low Whale Activity") participationScore -= 0.1;

  let total =
    structureScore +
    riskScore +
    rangeScore +
    momentumScore +
    participationScore;

  if (total > 8.8) total = 8.8;
  if (total < 1.5) total = 1.5;

  return {
    total: Number(total.toFixed(1)),
    structureScore: Number(structureScore.toFixed(1)),
    riskScore: Number(riskScore.toFixed(1)),
    rangeScore: Number(rangeScore.toFixed(1)),
    momentumScore: Number(momentumScore.toFixed(1)),
    participationScore: Number(participationScore.toFixed(1)),
  };
}

function getAttractivenessLabel(score: number): string {
  if (score >= 8.5) return "Very Attractive";
  if (score >= 7) return "Attractive";
  if (score >= 5) return "Balanced";
  if (score >= 3) return "Selective";
  return "Unattractive";
}

function getShortTermRegime(
  change24h: number,
  buyPressure: number,
  sellPressure: number,
  whaleDirection: string
): string {
  const flowEdge =
    Math.abs(buyPressure - sellPressure) / (buyPressure + sellPressure || 1);

  if (change24h > 2 && flowEdge > 0.15 && whaleDirection === "Bullish") {
    return "Strong Bullish";
  }

  if (change24h < -2 && flowEdge > 0.15 && whaleDirection === "Bearish") {
    return "Strong Bearish";
  }

  if (change24h > 1) return "Bullish";
  if (change24h < -1) return "Bearish";

  return "Neutral";
}

function getMediumTermRegime(
  zone: string,
  whaleDirection: string,
  zoneScore: number
): string {
  if (
    (zone === "Deep Value Zone" || zone === "Accumulation Zone") &&
    whaleDirection === "Bullish"
  ) {
    return "Accumulation Phase";
  }

  if (zoneScore >= 7) {
    return "Re-Accumulation";
  }

  if (zone === "Fair Value Zone") {
    return "Transition Phase";
  }

  return "Distribution Phase";
}

function getLongTermRegime(
  price: number,
  ma200w: number,
  zone: string
): string {
  if (ma200w <= 0) return "Neutral";

  const ratio = price / ma200w;

  if (ratio < 1.1 && zone !== "Overheated Zone") {
    return "Long-Term Accumulation";
  }

  if (ratio < 1.6) {
    return "Growth Structure";
  }

  return "Overextended Cycle";
}

function getZoneExplanation(zone: string): string {
  if (zone === "Deep Value Zone") {
    return "Bitcoin is in the cheapest part of its broader 52-week structure.";
  }
  if (zone === "Accumulation Zone") {
    return "Bitcoin is in the core long-term accumulation band.";
  }
  if (zone === "Fair Value Zone") {
    return "Bitcoin is in the middle of its broader structure.";
  }
  if (zone === "Premium Zone") {
    return "Bitcoin is above fair value and closer to an expensive area.";
  }
  return "Bitcoin is in the upper extreme of its yearly structure.";
}

function getIntelligenceComment(
  regime: string,
  bias: string,
  risk: string,
  zone: string,
  score: number
): string {
  if (risk === "Late Pump Risk") {
    return "Price is high in structure while participation quality is weakening.";
  }

  if (risk === "Accumulation Opportunity") {
    return "Structure, price location and stronger participation are aligned positively.";
  }

  if (zone === "Fair Value Zone" && bias === "Neutral Bias") {
    return "BTC is in a balanced area of the cycle. Better for patience than aggression.";
  }

  if (score >= 8) {
    return "Current structure looks attractive for long-term investors.";
  }

  if (score <= 3) {
    return "Current structure looks expensive relative to the medium-term framework.";
  }

  if (regime === "Bull Expansion") {
    return "Momentum is constructive, but structure still matters more than hype.";
  }

  return "Focus on price location first, then on participation quality.";
}

function getEarlyRiskWarning(
  riskLevel: string,
  riskState: string,
  stableBiasLabel: string,
  whaleLabel: string,
  shortTermRegime: string,
  currentZone: string
): EarlyRiskWarningResult {
  let warningScore = 0;

  if (riskLevel === "Medium Risk") warningScore += 1;
  if (riskLevel === "Medium–High Risk") warningScore += 2;
  if (riskLevel === "High Risk") warningScore += 3;

  if (riskState === "Elevated Risk") warningScore += 1;
  if (riskState === "Late Pump Risk") warningScore += 2;

  if (stableBiasLabel === "Distribution Risk") warningScore += 2;
  if (whaleLabel === "Whale Distribution") warningScore += 1;
  if (shortTermRegime === "Bearish" || shortTermRegime === "Strong Bearish") {
    warningScore += 1;
  }

  if (currentZone === "Premium Zone") warningScore += 1;
  if (currentZone === "Overheated Zone") warningScore += 2;
  if (currentZone === "Deep Value Zone" || currentZone === "Accumulation Zone") {
    warningScore -= 1;
  }

  if (warningScore <= 1) {
    return {
      label: "Risk Stable",
      strength: "Low",
      note:
        "The environment does not currently show strong early deterioration signals. Risk still exists, but the broader structure is not flashing a clear warning yet.",
    };
  }

  if (warningScore <= 3) {
    return {
      label: "Risk Rising",
      strength: "Medium",
      note:
        "Some early signs of structural weakening are appearing. This is not a full breakdown signal, but it does suggest that risk is starting to build beneath the surface.",
    };
  }

  return {
    label: "Risk Active",
    strength: "High",
    note:
      "Multiple inputs now suggest that market risk is no longer only theoretical. The environment is becoming less supportive and downside sensitivity is more relevant.",
    };
  };
  
function getLinkToMarket(
  riskLevel: string,
  currentZone: string,
  stableBiasLabel: string,
  warningLabel: string
): string[] {
  if (
    (currentZone === "Deep Value Zone" || currentZone === "Accumulation Zone") &&
    stableBiasLabel === "Accumulation Bias" &&
    warningLabel === "Risk Stable"
  ) {
    return [
      "Use Market to confirm that the broader phase still supports accumulation rather than renewed sell-off pressure.",
      "Check whether the current Market scenario still points to bottom-building or constructive recovery conditions.",
      "Watch if Market value zones continue to support the current attractiveness reading.",
    ];
  }

  if (
    riskLevel === "Medium–High Risk" ||
    riskLevel === "High Risk" ||
    warningLabel === "Risk Active"
  ) {
    return [
      "Use Market to confirm whether the broader cycle is shifting toward renewed downside or late-cycle risk.",
      "Check whether the Market Scenario Engine is weakening the current investment thesis.",
      "Watch if macro support levels in Market are still holding or starting to fail.",
    ];
  }

  return [
    "Use Market to confirm whether the broader phase supports this intelligence reading or still remains mixed.",
    "Check whether the Market scenario still aligns with the current risk and attractiveness profile.",
    "Watch if macro structure in Market is strengthening enough to validate this environment.",
  ];
}

export default function IntelligenceScreen() {
  // PREMIUM ACCESS TOGGLE: change false -> true for local premium testing
  const hasPremiumAccess = true;
  const [data, setData] = useState<IntelligenceData | null>(null);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [lastUpdated, setLastUpdated] = useState<Date | null>(null);
  const [error, setError] = useState("");
  const [liveOn, setLiveOn] = useState(true);

  const biasHistoryRef = useRef<BiasResult[]>([]);
  const [stableBias, setStableBias] = useState<BiasResult>({
    label: "Neutral Bias",
    confidence: 50,
    note: "Waiting for stable participation data.",
  });

  const loadData = async (): Promise<void> => {
    try {
      setError("");
      const result = await getIntelligenceData();
      setData(result);
      setLastUpdated(new Date());
    } catch (err) {
      console.log("Intelligence screen error:", err);
      setError("Failed to load live Binance data");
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

  const price = data?.price ?? 0;
  const change24h = data?.change24h ?? 0;
  const buyPressure = data?.buyPressure ?? 0;
  const sellPressure = data?.sellPressure ?? 0;
  const largeBuyValue = data?.largeBuyValue ?? 0;
  const largeSellValue = data?.largeSellValue ?? 0;
  const whaleBuyValue = data?.whaleBuyValue ?? 0;
  const whaleSellValue = data?.whaleSellValue ?? 0;
  const institutionalBuyValue = data?.institutionalBuyValue ?? 0;
  const institutionalSellValue = data?.institutionalSellValue ?? 0;
  const yearlyHigh = data?.yearlyHigh ?? 0;
  const yearlyLow = data?.yearlyLow ?? 0;
  const ma200w = data?.ma200w ?? 0;
  const deepValueUpper = data?.deepValueUpper ?? 0;
  const accumulationUpper = data?.accumulationUpper ?? 0;
  const fairValueUpper = data?.fairValueUpper ?? 0;
  const premiumUpper = data?.premiumUpper ?? 0;

  const regime = getMarketRegime(change24h);
  const flowPulse = getFlowPulse(buyPressure, sellPressure, change24h);

  const rawBias = useMemo(
    () =>
      computeRawInvestorBias(
        buyPressure,
        sellPressure,
        largeBuyValue,
        largeSellValue,
        whaleBuyValue,
        whaleSellValue,
        change24h,
        price,
        ma200w
      ),
    [
      buyPressure,
      sellPressure,
      largeBuyValue,
      largeSellValue,
      whaleBuyValue,
      whaleSellValue,
      change24h,
      price,
      ma200w,
    ]
  );

  useEffect(() => {
    biasHistoryRef.current = [...biasHistoryRef.current, rawBias].slice(-4);

    const history = biasHistoryRef.current;
    const labels = history.map((item) => item.label);

    const accumulationCount = labels.filter(
      (label) => label === "Accumulation Bias"
    ).length;

    const distributionCount = labels.filter(
      (label) => label === "Distribution Risk"
    ).length;

    if (accumulationCount >= 3) {
      const avgConfidence = Math.round(
        history
          .filter((item) => item.label === "Accumulation Bias")
          .reduce((sum, item) => sum + item.confidence, 0) / accumulationCount
      );

      setStableBias({
        label: "Accumulation Bias",
        confidence: avgConfidence,
        note: "Buy-side participation has held its edge across multiple updates.",
      });
      return;
    }

    if (distributionCount >= 3) {
      const avgConfidence = Math.round(
        history
          .filter((item) => item.label === "Distribution Risk")
          .reduce((sum, item) => sum + item.confidence, 0) / distributionCount
      );

      setStableBias({
        label: "Distribution Risk",
        confidence: avgConfidence,
        note: "Sell-side participation has held its edge across multiple updates.",
      });
      return;
    }

    setStableBias({
      label: "Neutral Bias",
      confidence: Math.max(50, Math.round(rawBias.confidence * 0.88)),
      note: "Fast flow is moving, but not yet stable enough for a stronger investor bias.",
    });
  }, [rawBias]);

  const whaleSignal = getWhaleSignal(
    largeBuyValue,
    largeSellValue,
    whaleBuyValue,
    whaleSellValue,
    institutionalBuyValue,
    institutionalSellValue
  );

  const currentZone = getCurrentZone(
    price,
    deepValueUpper,
    accumulationUpper,
    fairValueUpper,
    premiumUpper
  );

  const riskState = getRiskState(currentZone, regime, whaleSignal.label, 5);

  const riskLevel = getRiskLevelDetailed(
    riskState,
    currentZone,
    stableBias.label,
    whaleSignal.label
  );

  const breakdown = getAttractivenessBreakdown(
    price,
    ma200w,
    riskLevel,
    currentZone,
    stableBias.label,
    whaleSignal.label
  );

  const zoneScore = breakdown.total;
  const attractiveness = getAttractivenessLabel(zoneScore);

  const shortTermRegime = getShortTermRegime(
    change24h,
    buyPressure,
    sellPressure,
    whaleSignal.direction
  );
  const mediumTermRegime = getMediumTermRegime(
    currentZone,
    whaleSignal.direction,
    zoneScore
  );
  const longTermRegime = getLongTermRegime(price, ma200w, currentZone);

  const earlyRisk = getEarlyRiskWarning(
    riskLevel,
    riskState,
    stableBias.label,
    whaleSignal.label,
    shortTermRegime,
    currentZone
  );

  const linkToMarket = getLinkToMarket(
    riskLevel,
    currentZone,
    stableBias.label,
    earlyRisk.label
  );

  if (loading && !data) {
    return (
      <SafeAreaView style={styles.safeArea} edges={["top"]}>
        <View style={styles.loadingWrap}>
          <Text style={styles.loadingTitle}>Intelligence</Text>
          <Text style={styles.loadingText}>
            Loading Bitcoin market intelligence...
          </Text>
        </View>
      </SafeAreaView>
    );
  }

  if (error && !data) {
    return (
      <SafeAreaView style={styles.safeArea} edges={["top"]}>
        <View style={styles.loadingWrap}>
          <Text style={styles.loadingTitle}>Intelligence</Text>
          <Text style={[styles.loadingText, { color: "#ff5c5c" }]}>{error}</Text>
        </View>
      </SafeAreaView>
    );
  }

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
            <Text style={styles.brand}>Intelligence</Text>
            <Text style={styles.headerSub}>Bitcoin Market Intelligence</Text>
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
          <Text style={styles.heroLabel}>Bitcoin Intelligence Snapshot</Text>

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

        <View style={styles.row}>
          <View style={[styles.smallCard, styles.cardGap]}>
            <Text style={styles.smallLabel}>Market Regime</Text>
            <Text style={styles.helpText}>
              Shows whether the current BTC environment looks expansionary, bearish, or balanced.
            </Text>
            <Text style={styles.whyLabel}>Why this matters</Text>
            <Text style={styles.whyText}>
              Helps investors avoid reading a bullish move the same way in a weak market and in a strong market.
            </Text>
            <View
              style={[
                styles.statusPill,
                { backgroundColor: `${getZoneColor(regime)}22` },
              ]}
            >
              <Text style={[styles.statusText, { color: getZoneColor(regime) }]}>
                {regime}
              </Text>
            </View>
          </View>

          <View style={styles.smallCard}>
            <Text style={styles.smallLabel}>Investor Bias</Text>
            <Text style={styles.helpText}>
              Smoothed investor signal based on repeated participation updates, not just one noisy refresh.
            </Text>
            <Text style={styles.whyLabel}>Why this matters</Text>
            <Text style={styles.whyText}>
              This behaves more like an investor signal and less like a twitchy intraday indicator.
            </Text>
            <View
              style={[
                styles.statusPill,
                { backgroundColor: `${getZoneColor(stableBias.label)}22` },
              ]}
            >
              <Text
                style={[
                  styles.statusText,
                  { color: getZoneColor(stableBias.label) },
                ]}
              >
                {stableBias.label}
              </Text>
            </View>
            <Text style={styles.metricInline}>
              Confidence: {stableBias.confidence}%
            </Text>
          </View>
        </View>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Flow Pulse</Text>
          <Text style={styles.helpTextBlock}>
            Fast live participation pulse based on current short-term trade flow.
          </Text>
          <Text style={styles.whyLabel}>Why this matters</Text>
          <Text style={styles.whyTextBlock}>
            Gives micro-context without letting short-term noise fully control the investor bias.
          </Text>

          <View
            style={[
              styles.zoneBadge,
              { backgroundColor: `${flowPulse.color}22` },
            ]}
          >
            <Text style={[styles.zoneBadgeText, { color: flowPulse.color }]}>
              {flowPulse.label}
            </Text>
          </View>

          <Text style={styles.insightText}>{flowPulse.text}</Text>
        </View>

        <View style={styles.row}>
          <View style={[styles.smallCard, styles.cardGap]}>
            <Text style={styles.smallLabel}>Risk State</Text>
            <Text style={styles.helpText}>
              Describes the current character of the market structure.
            </Text>
            <Text style={styles.whyLabel}>Why this matters</Text>
            <Text style={styles.whyText}>
              Explains why the market feels safe, mixed, or overheated.
            </Text>
            <View
              style={[
                styles.statusPill,
                { backgroundColor: `${getZoneColor(riskState)}22` },
              ]}
            >
              <Text style={[styles.statusText, { color: getZoneColor(riskState) }]}>
                {riskState}
              </Text>
            </View>
          </View>

          <View style={styles.smallCard}>
            <Text style={styles.smallLabel}>Risk Level</Text>
            <Text style={styles.helpText}>
              More precise investor-friendly risk classification.
            </Text>
            <Text style={styles.whyLabel}>Why this matters</Text>
            <Text style={styles.whyText}>
              Makes the structural message easier to read with less ambiguity than simple low/high labels.
            </Text>
            <View
              style={[
                styles.statusPill,
                { backgroundColor: `${getZoneColor(riskLevel)}22` },
              ]}
            >
              <Text style={[styles.statusText, { color: getZoneColor(riskLevel) }]}>
                {riskLevel}
              </Text>
            </View>
          </View>
        </View>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Investor Attractiveness</Text>
          <Text style={styles.helpTextBlock}>
            Conservative composite score based mainly on structure, risk and long-term positioning, with only small participation adjustments.
          </Text>
          <Text style={styles.whyLabel}>Why this matters</Text>
          <Text style={styles.whyTextBlock}>
            This score is intentionally stricter now, so high readings should feel more earned and more trustworthy.
          </Text>

          <Text style={styles.scoreValue}>{zoneScore.toFixed(1)} / 10</Text>
          <Text style={styles.scoreSub}>{attractiveness}</Text>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Long-Term Positioning</Text>
            <Text style={styles.metricValue}>
              {breakdown.rangeScore >= 0 ? "+" : ""}
              {breakdown.rangeScore.toFixed(1)}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Risk Profile</Text>
            <Text style={styles.metricValue}>
              {breakdown.riskScore >= 0 ? "+" : ""}
              {breakdown.riskScore.toFixed(1)}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Structure</Text>
            <Text style={styles.metricValue}>
              {breakdown.structureScore >= 0 ? "+" : ""}
              {breakdown.structureScore.toFixed(1)}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Momentum Penalty</Text>
            <Text style={styles.metricValue}>
              {breakdown.momentumScore >= 0 ? "+" : ""}
              {breakdown.momentumScore.toFixed(1)}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Participation Adjustment</Text>
            <Text style={styles.metricValue}>
              {breakdown.participationScore >= 0 ? "+" : ""}
              {breakdown.participationScore.toFixed(1)}
            </Text>
          </View>
        </View>

        <PremiumGate
          hasAccess={hasPremiumAccess}
          title="Unlock Pro Timeframe Read"
          subtitle="See how short-, medium- and long-term structure align before trusting the intelligence signal too much."
          bullets={[
            "Short-term vs long-term context",
            "Multi-timeframe structure alignment",
            "Cleaner regime interpretation",
            "Better investor timing context",
          ]}
        >
          <View style={styles.card}>
            <Text style={styles.cardTitle}>Timeframe Layer</Text>
            <Text style={styles.helpTextBlock}>
              Splits the market view into short-, medium-, and long-term structure so the signal is easier to interpret.
            </Text>
            <Text style={styles.whyLabel}>Why this matters</Text>
            <Text style={styles.whyTextBlock}>
              Prevents you from mixing a short-term bounce with a real long-term improvement in structure.
            </Text>

            <View style={styles.metricRow}>
              <Text style={styles.metricLabel}>Short-Term</Text>
              <Text
                style={[
                  styles.metricValue,
                  { color: getZoneColor(shortTermRegime) },
                ]}
              >
                {shortTermRegime}
              </Text>
            </View>

            <View style={styles.metricDivider} />

            <View style={styles.metricRow}>
              <Text style={styles.metricLabel}>Medium-Term</Text>
              <Text
                style={[
                  styles.metricValue,
                  { color: getZoneColor(mediumTermRegime) },
                ]}
              >
                {mediumTermRegime}
              </Text>
            </View>

            <View style={styles.metricDivider} />

            <View style={styles.metricRow}>
              <Text style={styles.metricLabel}>Long-Term</Text>
              <Text
                style={[
                  styles.metricValue,
                  { color: getZoneColor(longTermRegime) },
                ]}
              >
                {longTermRegime}
              </Text>
            </View>
          </View>
        </PremiumGate>

        <PremiumGate
          hasAccess={hasPremiumAccess}
          title="Unlock Pro Intelligence Read"
          subtitle="See the deeper explanation behind the current intelligence signal and what this zone means for investors."
          bullets={[
            "What this structural zone really means",
            "Why the current signal looks this way",
            "How smart money may read this setup",
            "Deeper investor interpretation",
          ]}
        >
          <View style={styles.card}>
            <Text style={styles.cardTitle}>Current Structural Zone</Text>
            <Text style={styles.helpTextBlock}>
              Shows where BTC sits inside its broader 52-week structure.
            </Text>
            <Text style={styles.whyLabel}>Why this matters</Text>
            <Text style={styles.whyTextBlock}>
              Price location matters. Buying in a cheap zone and buying in an overheated zone are very different decisions.
            </Text>

            <View
              style={[
                styles.zoneBadge,
                { backgroundColor: `${getZoneColor(currentZone)}22` },
              ]}
            >
              <Text
                style={[
                  styles.zoneBadgeText,
                  { color: getZoneColor(currentZone) },
                ]}
              >
                {currentZone}
              </Text>
            </View>

            <Text style={styles.insightText}>{getZoneExplanation(currentZone)}</Text>

            <View style={styles.metricDivider} />

            <Text style={styles.insightText}>
              {getIntelligenceComment(
                regime,
                stableBias.label,
                riskState,
                currentZone,
                zoneScore
              )}
            </Text>
          </View>
        </PremiumGate>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Structural Zone Engine</Text>
          <Text style={styles.helpTextBlock}>
            These thresholds define why BTC is classified as cheap, fair, premium or overheated.
          </Text>
          <Text style={styles.whyLabel}>Why this matters</Text>
          <Text style={styles.whyTextBlock}>
            Gives transparency to the model, so you can see what price levels are driving the zone logic.
          </Text>

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>200W Moving Average</Text>
            <Text style={styles.metricValue}>{formatMoney(ma200w)}</Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Deep Value Threshold</Text>
            <Text style={[styles.metricValue, { color: "#00d09c" }]}>
              {formatMoney(deepValueUpper)}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Accumulation Threshold</Text>
            <Text style={[styles.metricValue, { color: "#00d09c" }]}>
              {formatMoney(accumulationUpper)}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Fair Value Threshold</Text>
            <Text style={[styles.metricValue, { color: "#f5b942" }]}>
              {formatMoney(fairValueUpper)}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Premium Threshold</Text>
            <Text style={[styles.metricValue, { color: "#ff5c5c" }]}>
              {formatMoney(premiumUpper)}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>52W Low / High</Text>
            <Text style={styles.metricValue}>
              {formatMoney(yearlyLow)} / {formatMoney(yearlyHigh)}
            </Text>
          </View>
        </View>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Early Risk Warning</Text>
          <Text style={styles.helpTextBlock}>
            Early warning layer that looks for the first signs of deterioration before a larger structural shift becomes obvious.
          </Text>
          <Text style={styles.whyLabel}>Why this matters</Text>
          <Text style={styles.whyTextBlock}>
            Helps investors see when the environment is starting to weaken even before the broader market phase fully changes.
          </Text>

          <View style={styles.rowCompact}>
            <View style={[styles.tinyStatCard, styles.cardGap]}>
              <Text style={styles.tinyLabel}>Signal</Text>
              <Text
                style={[
                  styles.tinyValue,
                  { color: getZoneColor(earlyRisk.label) },
                ]}
              >
                {earlyRisk.label}
              </Text>
            </View>

            <View style={styles.tinyStatCard}>
              <Text style={styles.tinyLabel}>Trigger Strength</Text>
              <Text
                style={[
                  styles.tinyValue,
                  { color: getZoneColor(earlyRisk.strength) },
                ]}
              >
                {earlyRisk.strength}
              </Text>
            </View>
          </View>

          <View style={styles.metricDivider} />

          <Text style={styles.insightText}>{earlyRisk.note}</Text>
        </View>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Whale Signal</Text>
          <Text style={styles.helpTextBlock}>
            Tracks larger visible participation across three size tiers instead of relying on a single whale threshold.
          </Text>
          <Text style={styles.whyLabel}>Why this matters</Text>
          <Text style={styles.whyTextBlock}>
            Lets you read not only true whales, but also visible large-flow participation before bigger players become obvious.
          </Text>

          <View
            style={[
              styles.zoneBadge,
              { backgroundColor: `${getZoneColor(whaleSignal.label)}22` },
            ]}
          >
            <Text
              style={[
                styles.zoneBadgeText,
                { color: getZoneColor(whaleSignal.label) },
              ]}
            >
              {whaleSignal.label}
            </Text>
          </View>

          <View style={styles.rowCompact}>
            <View style={[styles.tinyStatCard, styles.cardGap]}>
              <Text style={styles.tinyLabel}>Activity</Text>
              <Text
                style={[
                  styles.tinyValue,
                  { color: getZoneColor(whaleSignal.activity) },
                ]}
              >
                {whaleSignal.activity}
              </Text>
            </View>

            <View style={[styles.tinyStatCard, styles.cardGap]}>
              <Text style={styles.tinyLabel}>Direction</Text>
              <Text
                style={[
                  styles.tinyValue,
                  { color: getZoneColor(whaleSignal.direction) },
                ]}
              >
                {whaleSignal.direction}
              </Text>
            </View>

            <View style={styles.tinyStatCard}>
              <Text style={styles.tinyLabel}>Confidence</Text>
              <Text
                style={[
                  styles.tinyValue,
                  { color: getZoneColor(whaleSignal.confidence) },
                ]}
              >
                {whaleSignal.confidence}
              </Text>
            </View>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Flow Strength</Text>
            <Text style={[styles.metricValue, { color: getZoneColor(whaleSignal.flowStrength) }]}>
              {whaleSignal.flowStrength}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Large Flow ($30k+)</Text>
            <Text style={styles.metricValue}>{whaleSignal.largeFlow}</Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Whale Flow ($100k+)</Text>
            <Text style={[styles.metricValue, { color: "#ffffff" }]}>{whaleSignal.whaleFlow}</Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Institutional Prints ($500k+)</Text>
            <Text style={[styles.metricValue, { color: "#ffffff" }]}>{whaleSignal.institutionalFlow}</Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Visible Buy Value</Text>
            <Text style={[styles.metricValue, { color: "#00d09c" }]}>
              {whaleSignal.buyValueText}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Visible Sell Value</Text>
            <Text style={[styles.metricValue, { color: "#ff5c5c" }]}>
              {whaleSignal.sellValueText}
            </Text>
          </View>

          <View style={styles.metricDivider} />

          <View style={styles.metricRow}>
            <Text style={styles.metricLabel}>Buy Ratio</Text>
            <Text style={[styles.metricValue, { color: "#00d09c" }]}>{whaleSignal.ratioText}</Text>
          </View>

          <View style={styles.metricDivider} />

          <Text style={styles.insightText}>{whaleSignal.note}</Text>
        </View>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Link To Market</Text>
          <Text style={styles.helpTextBlock}>
            Use Market to confirm whether this intelligence view is aligned with the broader cycle and scenario structure.
          </Text>
          <Text style={styles.whyLabel}>Why this matters</Text>
          <Text style={styles.whyTextBlock}>
            Intelligence evaluates the quality of the environment. Market tells you whether the broader phase still supports that reading.
          </Text>

          {linkToMarket.map((item, index) => (
            <View key={`${item}-${index}`}>
              <Text style={styles.insightText}>• {item}</Text>
              {index !== linkToMarket.length - 1 ? (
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
  rowCompact: {
    flexDirection: "row",
    marginBottom: 4,
  },
  smallCard: {
    flex: 1,
    backgroundColor: "#0d1728",
    borderRadius: 15,
    padding: 12,
    borderWidth: 1,
    borderColor: "#182338",
  },
  tinyStatCard: {
    flex: 1,
    backgroundColor: "#0b1524",
    borderRadius: 13,
    padding: 10,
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
  tinyLabel: {
    color: "#94a3b8",
    fontSize: 10,
    marginBottom: 6,
  },
  tinyValue: {
    color: "#ffffff",
    fontSize: 12,
    fontWeight: "700",
  },
  helpText: {
    color: "#7c8aa5",
    fontSize: 11,
    lineHeight: 16,
    marginBottom: 8,
  },
  helpTextBlock: {
    color: "#7c8aa5",
    fontSize: 11,
    lineHeight: 16,
    marginBottom: 8,
  },
  whyLabel: {
    color: "#ffffff",
    fontSize: 10,
    fontWeight: "800",
    textTransform: "uppercase",
    letterSpacing: 0.4,
    marginBottom: 4,
  },
  whyText: {
    color: "#94a3b8",
    fontSize: 10,
    lineHeight: 15,
    marginBottom: 10,
  },
  whyTextBlock: {
    color: "#94a3b8",
    fontSize: 10,
    lineHeight: 15,
    marginBottom: 10,
  },
  statusPill: {
    alignSelf: "flex-start",
    borderRadius: 999,
    paddingHorizontal: 10,
    paddingVertical: 6,
  },
  statusText: {
    fontSize: 11,
    fontWeight: "800",
  },
  scoreValue: {
    color: "#ffffff",
    fontSize: 22,
    fontWeight: "800",
  },
  scoreSub: {
    color: "#94a3b8",
    fontSize: 11,
    marginTop: 4,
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
  metricValue: {
    color: "#ffffff",
    fontSize: 12,
    fontWeight: "800",
    textAlign: "right",
    flexShrink: 1,
  },
  metricInline: {
    color: "#94a3b8",
    fontSize: 11,
    marginTop: 8,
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
});