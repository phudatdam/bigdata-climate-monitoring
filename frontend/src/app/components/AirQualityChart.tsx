import { LineChart, Line, XAxis, YAxis, CartesianGrid, Tooltip, ResponsiveContainer, Legend, ReferenceLine } from "recharts";
import type { AirQualityData } from "../types/weather";
import { closestAirQualityObservation, formatVietnamTimestamp, getObservationFreshness } from "../utils/observationTime";

interface AirQualityChartProps {
  data: AirQualityData[];
  selectedTimestamp: string;
}

const COLORS: Record<string, string> = { "open-meteo": "#2563eb", aqicn: "#ea580c" };
const colorOf = (source: string) => COLORS[source] ?? "#6b7280";
const sourceOf = (entry: AirQualityData) => entry.source ?? "unknown";

// One row per timestamp, one column per source, so sources are never joined into one line.
function seriesBySource(data: AirQualityData[], field: "aqi" | "pm25") {
  const rows = new Map<number, Record<string, number>>();
  const sources = new Set<string>();
  for (const entry of data) {
    const value = entry[field];
    if (value === null) continue;
    const time = new Date(entry.timestamp).getTime();
    sources.add(sourceOf(entry));
    rows.set(time, { ...rows.get(time), time, [sourceOf(entry)]: value });
  }
  return { rows: [...rows.values()].sort((a, b) => a.time - b.time), sources: [...sources].sort() };
}

export function AirQualityChart({ data, selectedTimestamp }: AirQualityChartProps) {
  const selected = new Date(selectedTimestamp).getTime();
  const charts = [
    { title: "US AQI", ...seriesBySource(data, "aqi") },
    { title: "PM2.5 (µg/m³)", ...seriesBySource(data, "pm25") },
  ];
  const readings = [...new Set(data.map(sourceOf))]
    .sort()
    .map((source) => closestAirQualityObservation(data.filter((e) => sourceOf(e) === source), selectedTimestamp))
    .filter((entry): entry is AirQualityData => entry !== null);

  return (
    <div className="bg-white rounded-lg shadow p-6 space-y-4">
      <h3 className="text-lg font-semibold text-gray-900">Air quality (24 hours, by source)</h3>

      <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
        {readings.map((entry) => (
          <div key={sourceOf(entry)} className="p-3 bg-gray-50 rounded-lg">
            <p className="text-sm font-medium" style={{ color: colorOf(sourceOf(entry)) }}>{sourceOf(entry)}</p>
            <p className="text-lg font-semibold text-gray-900">
              AQI {entry.aqi ?? "—"} · PM2.5 {entry.pm25 === null ? "—" : `${entry.pm25.toFixed(1)} µg/m³`}
            </p>
            <p className="text-xs text-gray-500">
              {formatVietnamTimestamp(entry.timestamp)} ICT · {getObservationFreshness(entry.timestamp)}
            </p>
          </div>
        ))}
        {readings.length === 0 && (
          <p className="text-sm text-gray-500">No air-quality reading within 90 minutes of the selected time.</p>
        )}
      </div>

      {charts.map((chart) => (
        <div key={chart.title}>
          <p className="text-sm text-gray-600 mb-1">{chart.title}</p>
          <ResponsiveContainer width="100%" height={220}>
            <LineChart data={chart.rows}>
              <CartesianGrid strokeDasharray="3 3" stroke="#e5e7eb" />
              <XAxis dataKey="time" type="number" scale="time" domain={["dataMin", "dataMax"]}
                tick={{ fontSize: 12 }} tickFormatter={(v) => formatVietnamTimestamp(new Date(v).toISOString())} />
              <YAxis tick={{ fontSize: 12 }} domain={[0, "auto"]} />
              <Tooltip labelFormatter={(v) => formatVietnamTimestamp(new Date(Number(v)).toISOString())} />
              <Legend />
              {chart.sources.map((source) => (
                <Line key={source} dataKey={source} stroke={colorOf(source)} strokeWidth={2} connectNulls dot={{ r: 2 }} />
              ))}
              {Number.isFinite(selected) && <ReferenceLine x={selected} stroke="#6366f1" strokeDasharray="4 3" />}
            </LineChart>
          </ResponsiveContainer>
        </div>
      ))}
    </div>
  );
}
