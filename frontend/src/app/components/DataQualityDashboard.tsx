import { useEffect, useState } from "react";
import { formatVietnamTimestamp } from "../utils/observationTime";

interface Quality {
  summary: null | {
    raw_rows: number; curated_rows: number; stations: number; first: string; last: string;
    generated_at: string; pm25_over_500: number; temp_out_of_range: number;
  };
  cells: { station_id: string; dataset: string; month: string; pct: number }[];
  freshStations: number;
}

const API_URL = import.meta.env.VITE_API_URL ?? "http://localhost:3001";
const number = (v: number) => v.toLocaleString("en-US");
const colour = (pct: number | undefined) =>
  pct === undefined ? "#e5e7eb" : pct >= 99 ? "#15803d" : pct >= 90 ? "#84cc16" : pct >= 50 ? "#f59e0b" : "#dc2626";

export function DataQualityDashboard() {
  const [data, setData] = useState<Quality | null>(null);
  const [failed, setFailed] = useState(false);
  const [dataset, setDataset] = useState("weather");

  useEffect(() => {
    fetch(`${API_URL}/api/quality`)
      .then((r) => (r.ok ? r.json() : Promise.reject()))
      .then(setData)
      .catch(() => setFailed(true));
  }, []);

  if (failed) return <p className="text-red-600">Could not load the quality report.</p>;
  if (!data) return <p className="text-gray-500">Loading…</p>;
  const s = data.summary;
  if (!s) return <p className="text-gray-500">No report yet. Run the processing.batch.quality_report Spark job.</p>;

  const cells = data.cells.filter((c) => c.dataset === dataset);
  // Every month between the first and last reading, so months with no data at all stay visible.
  const months: string[] = [];
  for (let d = new Date(`${s.first.slice(0, 7)}-01T00:00:00Z`); d <= new Date(s.last); d.setUTCMonth(d.getUTCMonth() + 1)) {
    months.push(d.toISOString().slice(0, 7));
  }
  const stations = [...new Set(data.cells.map((c) => c.station_id))].sort();
  const lookup = new Map(cells.map((c) => [`${c.station_id}|${c.month}`, c.pct]));
  const average = cells.length ? cells.reduce((sum, c) => sum + c.pct, 0) / (stations.length * months.length) : 0;
  const card = (title: string, value: string, note: string) => (
    <div className="bg-white rounded-lg shadow p-5">
      <p className="text-sm text-gray-500">{title}</p>
      <p className="text-3xl font-semibold text-gray-900">{value}</p>
      <p className="text-xs text-gray-500">{note}</p>
    </div>
  );

  return (
    <div className="space-y-6">
      <div className="grid gap-4 md:grid-cols-3">
        {card("Completeness", `${average.toFixed(1)}%`, `${dataset}, station-months from ${months[0]}`)}
        {card("Stations updated in the last 3 h", `${data.freshStations}/${s.stations}`, "live stream")}
        {card("Rows removed", number(s.raw_rows - s.curated_rows), "duplicates or invalid rows")}
      </div>

      <div className="bg-white rounded-lg shadow p-5">
        <h3 className="font-semibold text-gray-900 mb-3">Batch pipeline (Spark)</h3>
        {[["Raw rows on HDFS", s.raw_rows], ["Curated unique records", s.curated_rows]].map(([label, value]) => (
          <div key={label} className="mb-2">
            <p className="text-sm text-gray-600">{label}: {number(value as number)}</p>
            <div className="h-4 rounded bg-blue-600" style={{ width: `${((value as number) / s.raw_rows) * 100}%` }} />
          </div>
        ))}
        <p className="text-xs text-gray-500 mt-2">
          PM2.5 above 500 µg/m³: {number(s.pm25_over_500)} · temperature outside −10…50 °C: {number(s.temp_out_of_range)} ·
          report built {formatVietnamTimestamp(`${s.generated_at}`)} ICT
        </p>
      </div>

      <div className="bg-white rounded-lg shadow p-5">
        <div className="flex flex-wrap items-center gap-2 mb-3">
          <h3 className="font-semibold text-gray-900 mr-auto">Coverage by province and month</h3>
          {["weather", "air_quality"].map((name) => (
            <button key={name} onClick={() => setDataset(name)}
              className={`px-3 py-1 rounded text-sm ${dataset === name ? "bg-blue-600 text-white" : "bg-gray-100 text-gray-700"}`}>
              {name === "weather" ? "Weather" : "Air quality"}
            </button>
          ))}
        </div>
        <p className="text-xs text-gray-500 mb-2">
          {months[0]} → {months[months.length - 1]} · green ≥99%, light green ≥90%, orange ≥50%, red &lt;50%, grey none
        </p>
        <div className="overflow-x-auto">
          {stations.map((station) => (
            <div key={station} className="flex items-center">
              <span className="w-32 shrink-0 text-xs text-gray-600 capitalize">{station}</span>
              {months.map((month) => {
                const pct = lookup.get(`${station}|${month}`);
                return <span key={month} title={`${station} ${month}: ${pct ?? 0}%`} className="h-3 min-w-[6px] flex-1"
                  style={{ background: colour(pct) }} />;
              })}
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}
