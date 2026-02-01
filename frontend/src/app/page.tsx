'use client';

import { useState, useEffect } from 'react';
import {
  Activity,
  Zap,
  Clock,
  AlertTriangle,
  CheckCircle2,
  Server,
  Database,
  Gauge,
  TrendingUp,
  RefreshCw,
  Settings
} from 'lucide-react';
import {
  LineChart,
  Line,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  ResponsiveContainer,
  AreaChart,
  Area,
} from 'recharts';
import { format } from 'date-fns';

// Types
interface Metrics {
  eventsPerSec: number;
  avgLatencyMs: number;
  errorRate: number;
  queueDepth: number;
  activeWorkers: number;
  consumerLag: number;
}

interface TimeSeriesPoint {
  timestamp: string;
  value: number;
}

interface EventTypeStat {
  eventType: string;
  count: number;
  avgLatencyMs: number;
  errorRate: number;
}

// Mock data generator for demo
const generateMockData = (): Metrics => ({
  eventsPerSec: Math.floor(Math.random() * 5000) + 1000,
  avgLatencyMs: Math.random() * 50 + 5,
  errorRate: Math.random() * 2,
  queueDepth: Math.floor(Math.random() * 1000),
  activeWorkers: Math.floor(Math.random() * 16) + 1,
  consumerLag: Math.floor(Math.random() * 500),
});

const generateThroughputData = (): TimeSeriesPoint[] => {
  const now = new Date();
  return Array.from({ length: 60 }, (_, i) => ({
    timestamp: format(new Date(now.getTime() - (59 - i) * 1000), 'HH:mm:ss'),
    value: Math.floor(Math.random() * 3000) + 2000,
  }));
};

const generateLatencyData = (): TimeSeriesPoint[] => {
  const now = new Date();
  return Array.from({ length: 60 }, (_, i) => ({
    timestamp: format(new Date(now.getTime() - (59 - i) * 1000), 'HH:mm:ss'),
    value: Math.random() * 30 + 10,
  }));
};

const generateEventTypeStats = (): EventTypeStat[] => [
  { eventType: 'user.clicked', count: 45230, avgLatencyMs: 12.3, errorRate: 0.1 },
  { eventType: 'order.created', count: 12450, avgLatencyMs: 45.6, errorRate: 0.5 },
  { eventType: 'payment.processed', count: 8920, avgLatencyMs: 89.2, errorRate: 1.2 },
  { eventType: 'session.started', count: 34100, avgLatencyMs: 8.1, errorRate: 0.05 },
  { eventType: 'user.viewed', count: 67800, avgLatencyMs: 5.4, errorRate: 0.02 },
];

// Components
function MetricCard({
  title,
  value,
  unit,
  icon: Icon,
  trend,
  color = 'blue'
}: {
  title: string;
  value: string | number;
  unit?: string;
  icon: React.ElementType;
  trend?: number;
  color?: 'blue' | 'green' | 'yellow' | 'red' | 'cyan';
}) {
  const colorClasses = {
    blue: 'from-blue-500/20 to-blue-600/5 border-blue-500/30',
    green: 'from-green-500/20 to-green-600/5 border-green-500/30',
    yellow: 'from-yellow-500/20 to-yellow-600/5 border-yellow-500/30',
    red: 'from-red-500/20 to-red-600/5 border-red-500/30',
    cyan: 'from-cyan-500/20 to-cyan-600/5 border-cyan-500/30',
  };

  const iconColors = {
    blue: 'text-blue-400',
    green: 'text-green-400',
    yellow: 'text-yellow-400',
    red: 'text-red-400',
    cyan: 'text-cyan-400',
  };

  return (
    <div className={`relative overflow-hidden rounded-2xl bg-gradient-to-br ${colorClasses[color]} border p-6 transition-all duration-300 hover:scale-[1.02]`}>
      <div className="flex items-start justify-between">
        <div>
          <p className="text-sm font-medium text-slate-400">{title}</p>
          <div className="mt-2 flex items-baseline gap-2">
            <span className="text-3xl font-bold text-white animate-count">{value}</span>
            {unit && <span className="text-lg text-slate-400">{unit}</span>}
          </div>
          {trend !== undefined && (
            <div className={`mt-2 flex items-center gap-1 text-sm ${trend >= 0 ? 'text-green-400' : 'text-red-400'}`}>
              <TrendingUp className={`h-4 w-4 ${trend < 0 ? 'rotate-180' : ''}`} />
              <span>{Math.abs(trend).toFixed(1)}%</span>
            </div>
          )}
        </div>
        <div className={`rounded-xl bg-slate-800/50 p-3 ${iconColors[color]}`}>
          <Icon className="h-6 w-6" />
        </div>
      </div>
      <div className="absolute -bottom-4 -right-4 h-24 w-24 rounded-full bg-gradient-to-br from-white/5 to-transparent blur-2xl" />
    </div>
  );
}

function ThroughputChart({ data }: { data: TimeSeriesPoint[] }) {
  return (
    <div className="card p-6">
      <div className="mb-4 flex items-center justify-between">
        <h3 className="text-lg font-semibold text-white">Event Throughput</h3>
        <div className="flex items-center gap-2 text-sm text-slate-400">
          <div className="status-dot status-healthy animate-pulse-live" />
          Live
        </div>
      </div>
      <div style={{ width: '100%', height: 256 }}>
        <ResponsiveContainer width="100%" height={256} minWidth={300}>
          <AreaChart data={data}>
            <defs>
              <linearGradient id="throughputGradient" x1="0" y1="0" x2="0" y2="1">
                <stop offset="0%" stopColor="#3b82f6" stopOpacity={0.4} />
                <stop offset="100%" stopColor="#3b82f6" stopOpacity={0} />
              </linearGradient>
            </defs>
            <CartesianGrid strokeDasharray="3 3" stroke="#334155" />
            <XAxis
              dataKey="timestamp"
              stroke="#64748b"
              tick={{ fontSize: 10 }}
              interval={14}
            />
            <YAxis stroke="#64748b" tick={{ fontSize: 10 }} />
            <Tooltip
              contentStyle={{
                backgroundColor: '#1e293b',
                border: '1px solid #475569',
                borderRadius: '8px',
              }}
              labelStyle={{ color: '#94a3b8' }}
            />
            <Area
              type="monotone"
              dataKey="value"
              stroke="#3b82f6"
              strokeWidth={2}
              fill="url(#throughputGradient)"
            />
          </AreaChart>
        </ResponsiveContainer>
      </div>
    </div>
  );
}

function LatencyChart({ data }: { data: TimeSeriesPoint[] }) {
  return (
    <div className="card p-6">
      <div className="mb-4 flex items-center justify-between">
        <h3 className="text-lg font-semibold text-white">Processing Latency</h3>
        <span className="rounded-full bg-cyan-500/20 px-3 py-1 text-xs font-medium text-cyan-400">
          P95
        </span>
      </div>
      <div style={{ width: '100%', height: 256 }}>
        <ResponsiveContainer width="100%" height={256} minWidth={300}>
          <LineChart data={data}>
            <CartesianGrid strokeDasharray="3 3" stroke="#334155" />
            <XAxis
              dataKey="timestamp"
              stroke="#64748b"
              tick={{ fontSize: 10 }}
              interval={14}
            />
            <YAxis stroke="#64748b" tick={{ fontSize: 10 }} unit="ms" />
            <Tooltip
              contentStyle={{
                backgroundColor: '#1e293b',
                border: '1px solid #475569',
                borderRadius: '8px',
              }}
              labelStyle={{ color: '#94a3b8' }}
              formatter={(value) => [`${Number(value).toFixed(2)} ms`, 'Latency']}
            />
            <Line
              type="monotone"
              dataKey="value"
              stroke="#0ea5e9"
              strokeWidth={2}
              dot={false}
            />
          </LineChart>
        </ResponsiveContainer>
      </div>
    </div>
  );
}

function EventTypeTable({ data }: { data: EventTypeStat[] }) {
  return (
    <div className="card p-6">
      <h3 className="mb-4 text-lg font-semibold text-white">Top Event Types</h3>
      <div className="overflow-x-auto">
        <table className="w-full">
          <thead>
            <tr className="border-b border-slate-700">
              <th className="pb-3 text-left text-sm font-medium text-slate-400">Event Type</th>
              <th className="pb-3 text-right text-sm font-medium text-slate-400">Count</th>
              <th className="pb-3 text-right text-sm font-medium text-slate-400">Avg Latency</th>
              <th className="pb-3 text-right text-sm font-medium text-slate-400">Error Rate</th>
            </tr>
          </thead>
          <tbody>
            {data.map((stat) => (
              <tr key={stat.eventType} className="border-b border-slate-800 last:border-0">
                <td className="py-3">
                  <span className="rounded-lg bg-slate-800 px-2 py-1 font-mono text-sm text-blue-400">
                    {stat.eventType}
                  </span>
                </td>
                <td className="py-3 text-right font-medium text-white">
                  {stat.count.toLocaleString()}
                </td>
                <td className="py-3 text-right text-slate-300">
                  {stat.avgLatencyMs.toFixed(1)} ms
                </td>
                <td className="py-3 text-right">
                  <span className={`${stat.errorRate > 1 ? 'text-red-400' : 'text-green-400'}`}>
                    {stat.errorRate.toFixed(2)}%
                  </span>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}

function SystemHealthPanel({ metrics }: { metrics: Metrics }) {
  return (
    <div className="card p-6">
      <h3 className="mb-4 text-lg font-semibold text-white">System Health</h3>
      <div className="space-y-4">
        <div className="flex items-center justify-between">
          <div className="flex items-center gap-3">
            <Server className="h-5 w-5 text-slate-400" />
            <span className="text-slate-300">API Server</span>
          </div>
          <div className="flex items-center gap-2">
            <div className="status-dot status-healthy" />
            <span className="text-sm text-green-400">Healthy</span>
          </div>
        </div>
        <div className="flex items-center justify-between">
          <div className="flex items-center gap-3">
            <Database className="h-5 w-5 text-slate-400" />
            <span className="text-slate-300">MongoDB</span>
          </div>
          <div className="flex items-center gap-2">
            <div className="status-dot status-healthy" />
            <span className="text-sm text-green-400">Connected</span>
          </div>
        </div>
        <div className="flex items-center justify-between">
          <div className="flex items-center gap-3">
            <Gauge className="h-5 w-5 text-slate-400" />
            <span className="text-slate-300">Queue Depth</span>
          </div>
          <span className="font-mono text-white">{metrics.queueDepth.toLocaleString()}</span>
        </div>
        <div className="flex items-center justify-between">
          <div className="flex items-center gap-3">
            <Activity className="h-5 w-5 text-slate-400" />
            <span className="text-slate-300">Active Workers</span>
          </div>
          <span className="font-mono text-white">{metrics.activeWorkers}</span>
        </div>
        <div className="flex items-center justify-between">
          <div className="flex items-center gap-3">
            <Clock className="h-5 w-5 text-slate-400" />
            <span className="text-slate-300">Consumer Lag</span>
          </div>
          <span className={`font-mono ${metrics.consumerLag > 100 ? 'text-yellow-400' : 'text-white'}`}>
            {metrics.consumerLag.toLocaleString()}
          </span>
        </div>
      </div>
    </div>
  );
}

export default function Dashboard() {
  const [isClient, setIsClient] = useState(false);
  const [metrics, setMetrics] = useState<Metrics | null>(null);
  const [throughputData, setThroughputData] = useState<TimeSeriesPoint[]>([]);
  const [latencyData, setLatencyData] = useState<TimeSeriesPoint[]>([]);
  const [eventTypeStats, setEventTypeStats] = useState<EventTypeStat[]>([]);
  const [lastUpdate, setLastUpdate] = useState<Date | null>(null);

  // Initialize data only on client side to avoid hydration mismatch
  useEffect(() => {
    setIsClient(true);
    setMetrics(generateMockData());
    setThroughputData(generateThroughputData());
    setLatencyData(generateLatencyData());
    setEventTypeStats(generateEventTypeStats());
    setLastUpdate(new Date());
  }, []);

  // Simulate real-time updates
  useEffect(() => {
    if (!isClient) return;

    const interval = setInterval(() => {
      setMetrics(generateMockData());
      setThroughputData(prev => [...prev.slice(1), {
        timestamp: format(new Date(), 'HH:mm:ss'),
        value: Math.floor(Math.random() * 3000) + 2000,
      }]);
      setLatencyData(prev => [...prev.slice(1), {
        timestamp: format(new Date(), 'HH:mm:ss'),
        value: Math.random() * 30 + 10,
      }]);
      setLastUpdate(new Date());
    }, 1000);

    return () => clearInterval(interval);
  }, [isClient]);

  // Show loading state during SSR
  if (!isClient || !metrics) {
    return (
      <div className="min-h-screen gradient-mesh flex items-center justify-center">
        <div className="text-center">
          <div className="h-16 w-16 animate-spin rounded-full border-4 border-blue-500 border-t-transparent mx-auto mb-4" />
          <p className="text-slate-400">Loading dashboard...</p>
        </div>
      </div>
    );
  }

  return (
    <div className="min-h-screen gradient-mesh">
      {/* Header */}
      <header className="sticky top-0 z-50 border-b border-slate-800 bg-slate-950/80 backdrop-blur-xl">
        <div className="mx-auto flex max-w-7xl items-center justify-between px-6 py-4">
          <div className="flex items-center gap-3">
            <div className="flex h-10 w-10 items-center justify-center rounded-xl bg-gradient-to-br from-blue-500 to-cyan-500">
              <Zap className="h-6 w-6 text-white" />
            </div>
            <div>
              <h1 className="text-xl font-bold text-white">Event Analytics</h1>
              <p className="text-xs text-slate-400">Real-time Processing Dashboard</p>
            </div>
          </div>
          <div className="flex items-center gap-4">
            <div className="flex items-center gap-2 rounded-lg bg-slate-800/50 px-3 py-2 text-sm">
              <RefreshCw className="h-4 w-4 text-slate-400" />
              <span className="text-slate-300">
                Updated {lastUpdate ? format(lastUpdate, 'HH:mm:ss') : '--:--:--'}
              </span>
            </div>
            <button className="rounded-lg bg-slate-800 p-2 text-slate-400 transition-colors hover:bg-slate-700 hover:text-white">
              <Settings className="h-5 w-5" />
            </button>
          </div>
        </div>
      </header>

      {/* Main Content */}
      <main className="mx-auto max-w-7xl px-6 py-8">
        {/* Metrics Cards */}
        <div className="mb-8 grid grid-cols-1 gap-6 sm:grid-cols-2 lg:grid-cols-4">
          <MetricCard
            title="Events / Second"
            value={metrics.eventsPerSec.toLocaleString()}
            icon={Zap}
            trend={5.2}
            color="blue"
          />
          <MetricCard
            title="Avg Latency"
            value={metrics.avgLatencyMs.toFixed(1)}
            unit="ms"
            icon={Clock}
            trend={-2.1}
            color="cyan"
          />
          <MetricCard
            title="Error Rate"
            value={metrics.errorRate.toFixed(2)}
            unit="%"
            icon={metrics.errorRate > 1 ? AlertTriangle : CheckCircle2}
            color={metrics.errorRate > 1 ? 'red' : 'green'}
          />
          <MetricCard
            title="Queue Depth"
            value={metrics.queueDepth.toLocaleString()}
            icon={Activity}
            color={metrics.queueDepth > 500 ? 'yellow' : 'green'}
          />
        </div>

        {/* Charts */}
        <div className="mb-8 grid grid-cols-1 gap-6 lg:grid-cols-2">
          <ThroughputChart data={throughputData} />
          <LatencyChart data={latencyData} />
        </div>

        {/* Bottom Section */}
        <div className="grid grid-cols-1 gap-6 lg:grid-cols-3">
          <div className="lg:col-span-2">
            <EventTypeTable data={eventTypeStats} />
          </div>
          <div>
            <SystemHealthPanel metrics={metrics} />
          </div>
        </div>
      </main>
    </div>
  );
}
