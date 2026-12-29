import { useEffect, useState, type ReactNode } from "react";
import { Bar, BarChart, CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";

interface Analysis {
  periods: string[];
  ranking: { city: string; rank: number; pm25_avg: number; days: number; days_over_who: number }[];
  monthly: { period: string; pm25: number | null; temp: number | null }[];
  patterns: { dimension: string; order: number; bucket: string; pm25_avg: number; pm25_deviation: number | null }[];
}

const API_URL = import.meta.env.VITE_API_URL ?? "http://localhost:3001";
const REGIONS = [["all", "Whole country"], ["bac", "North"], ["trung", "Central"], ["nam", "South"]];

function Panel({ title, note, children }: { title: string; note: string; children: ReactNode }) {
  return (
    <div className="bg-white rounded-lg shadow p-5">
      <h3 className="font-semibold text-gray-900">{title}</h3>
      <p className="text-xs text-gray-500 mb-3">{note}</p>
      {children}
    </div>
  );
}

export function AnalysisDashboard() {
  const [period, setPeriod] = useState("all");
  const [region, setRegion] = useState("all");
  const [data, setData] = useState<Analysis | null>(null);
  const [failed, setFailed] = useState(false);

  useEffect(() => {
    fetch(`${API_URL}/api/analysis?period=${period}&region=${region}`)
      .then((r) => (r.ok ? r.json() : Promise.reject()))
      .then((body) => { setData(body); setFailed(false); })
      .catch(() => setFailed(true));
  }, [period, region]);

  if (failed) return <p className="text-red-600">Could not load the analysis.</p>;
  if (!data) return <p className="text-gray-500">Loading…</p>;
  if (data.periods.length === 0) return <p className="text-gray-500">No results yet. Run the processing.batch.views Spark job.</p>;

  const max = Math.max(...data.ranking.map((r) => r.pm25_avg), 1);
  const select = "border border-gray-300 rounded px-2 py-1 text-sm bg-white";
  const chart = (rows: object[], x: string, y: string, kind: "line" | "bar", unit: string) => (
    <ResponsiveContainer width="100%" height={220}>
      {kind === "line" ? (
        <LineChart data={rows}>
          <CartesianGrid strokeDasharray="3 3" stroke="#e5e7eb" />
          <XAxis dataKey={x} tick={{ fontSize: 11 }} />
          <YAxis tick={{ fontSize: 11 }} unit={unit} />
          <Tooltip formatter={(v) => Number(v).toFixed(1)} />
          <Line dataKey={y} stroke="#2563eb" strokeWidth={2} dot={false} />
        </LineChart>
      ) : (
        <BarChart data={rows}>
          <CartesianGrid strokeDasharray="3 3" stroke="#e5e7eb" />
          <XAxis dataKey={x} tick={{ fontSize: 11 }} />
          <YAxis tick={{ fontSize: 11 }} unit={unit} />
          <Tooltip formatter={(v) => Number(v).toFixed(1)} />
          <Bar dataKey={y} fill="#0f766e" />
        </BarChart>
      )}
    </ResponsiveContainer>
  );
  const pattern = (dimension: string) =>
    data.patterns.filter((p) => p.dimension === dimension).sort((a, b) => a.order - b.order);

  return (
    <div className="space-y-6">
      <p className="text-sm text-gray-600">
        Spark batch over Open-Meteo history to the end of 2025 (model output, not station readings).
      </p>

      <Panel title="Top 10 provinces by PM2.5"
        note="Mean of daily values, µg/m³. Days above 15 µg/m³ (WHO 24-hour guideline). Neighbouring provinces in one model grid cell share a rank.">
        <select className={select} value={period} onChange={(e) => setPeriod(e.target.value)}>
          {data.periods.map((p) => <option key={p} value={p}>{p === "all" ? "All years" : p}</option>)}
        </select>
        <div className="mt-3 space-y-1">
          {data.ranking.map((r) => (
            <div key={r.city} className="flex items-center gap-2 text-sm">
              <span className="w-6 text-right text-gray-500">{r.rank}</span>
              <span className="w-28 shrink-0">{r.city}</span>
              <div className="flex-1"><div className="h-4 rounded bg-orange-500" style={{ width: `${(r.pm25_avg / max) * 100}%` }} /></div>
              <span className="w-12 text-right font-medium">{r.pm25_avg.toFixed(1)}</span>
              <span className="w-24 text-right text-xs text-gray-500">{r.days_over_who}/{r.days} days</span>
            </div>
          ))}
        </div>
      </Panel>

      <div className="grid gap-6 lg:grid-cols-2">
        <Panel title="Monthly PM2.5, mean of provinces" note="From August 2022.">
          {chart(data.monthly.filter((m) => m.pm25 !== null), "period", "pm25", "line", "")}
        </Panel>
        <Panel title="Monthly temperature, mean of provinces" note="From 2018 (2017 covers only 30 provinces), °C.">
          {chart(data.monthly.filter((m) => m.temp !== null), "period", "temp", "line", "")}
        </Panel>
      </div>

      <select className={select} value={region} onChange={(e) => setRegion(e.target.value)}>
        {REGIONS.map(([value, label]) => <option key={value} value={value}>{label}</option>)}
      </select>
      <div className="grid gap-6 lg:grid-cols-3">
        <Panel title="PM2.5 by hour" note="Vietnam time, µg/m³.">{chart(pattern("hour"), "bucket", "pm25_avg", "line", "")}</Panel>
        <Panel title="Effect of wind" note="Difference from the same province, month and hour. Association, not proof of cause.">
          {chart(pattern("wind"), "bucket", "pm25_deviation", "bar", "")}
        </Panel>
        <Panel title="Effect of rain" note="Same comparison as for wind.">{chart(pattern("rain"), "bucket", "pm25_deviation", "bar", "")}</Panel>
      </div>
    </div>
  );
}
