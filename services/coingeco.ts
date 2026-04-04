export type DashboardData = {
  btcPrice: number;
  btcChange24h: number;
  totalMarketCapUsd: number;
  btcDominance: number;
};

export async function getDashboardData(): Promise<DashboardData> {
  const [priceRes, globalRes] = await Promise.all([
    fetch(
      "https://revelix-backend.onrender.com/api/dashboard"
    ),
    fetch("https://revelix-backend.onrender.com/api/dashboard"),
  ]);

  if (!priceRes.ok) {
    throw new Error(`Price request failed: ${priceRes.status}`);
  }

  if (!globalRes.ok) {
    throw new Error(`Global request failed: ${globalRes.status}`);
  }

  const priceJson = await priceRes.json();
  const globalJson = await globalRes.json();

  const btcPrice = Number(priceJson?.bitcoin?.usd ?? 0);
  const btcChange24h = Number(priceJson?.bitcoin?.usd_24h_change ?? 0);
  const totalMarketCapUsd = Number(globalJson?.data?.total_market_cap?.usd ?? 0);
  const btcDominance = Number(globalJson?.data?.market_cap_percentage?.btc ?? 0);

  return {
    btcPrice,
    btcChange24h,
    totalMarketCapUsd,
    btcDominance,
  };
}

export function formatMoney(value: number): string {
  return new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "USD",
    maximumFractionDigits: value >= 1000 ? 0 : 2,
  }).format(value);
}

export function formatPercent(value: number): string {
  return `${value >= 0 ? "+" : ""}${value.toFixed(2)}%`;
}