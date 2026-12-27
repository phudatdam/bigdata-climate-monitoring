import { useEffect, useState } from "react";
import { formatVietnamTimestamp } from "../utils/observationTime";

interface AqiAlert {
  station: string;
  source: string;
  windowStart: string;
  windowEnd: string;
  aqiAvg: number;
  readings: number;
}

const API_URL = import.meta.env.VITE_API_URL ?? "http://localhost:3001";

export function ActiveAlerts() {
  const [alerts, setAlerts] = useState<AqiAlert[] | null>(null);
  const [failed, setFailed] = useState(false);

  useEffect(() => {
    const load = () =>
      fetch(`${API_URL}/api/alerts`)
        .then((r) => (r.ok ? r.json() : Promise.reject()))
        .then((body) => { setAlerts(body.alerts); setFailed(false); })
        .catch(() => setFailed(true));
    load();
    const timer = setInterval(load, 60_000);
    return () => clearInterval(timer);
  }, []);

  return (
    <div className="bg-white rounded-lg shadow p-6">
      <h3 className="text-lg font-semibold text-gray-900">AQI alerts, all provinces</h3>
      <p className="text-xs text-gray-500 mb-3">Spark Streaming: 3-hour window average US AQI above 100.</p>
      {failed && <p className="text-sm text-red-600">Could not load alerts.</p>}
      {!failed && alerts?.length === 0 && <p className="text-sm text-gray-500">No active alert in the last 6 hours.</p>}
      <div className="grid gap-2 sm:grid-cols-2 lg:grid-cols-3">
        {alerts?.map((a) => (
          <div key={`${a.station}|${a.source}`} className="rounded-lg bg-orange-50 border border-orange-200 p-3">
            <p className="font-medium text-gray-900 capitalize">{a.station} · AQI {Math.round(a.aqiAvg)}</p>
            <p className="text-xs text-gray-600">
              {a.source} · {a.readings} readings · until {formatVietnamTimestamp(a.windowEnd)} ICT
            </p>
          </div>
        ))}
      </div>
    </div>
  );
}
