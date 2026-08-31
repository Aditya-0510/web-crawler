import {
  Area,
  AreaChart,
  CartesianGrid,
  Legend,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';

import { colorAt, type TimeRow } from './chartUtils';
import { formatClockTime } from '@/utils/format';

interface TimeSeriesChartProps {
  rows: TimeRow[];
  seriesNames: string[];
  variant?: 'area' | 'line';
  /** Formats the y-axis and tooltip values. */
  valueFormatter?: (value: number) => string;
  colors?: Record<string, string>;
}

const AXIS_STYLE = { fontSize: 11, fill: '#5b6472' } as const;
const AXIS_STROKE = '#e3e6ec';
const TOOLTIP_STYLE = {
  borderRadius: 8,
  border: `1px solid ${AXIS_STROKE}`,
  fontSize: 12,
  boxShadow: '0 4px 12px rgb(0 0 0 / 0.08)',
} as const;

// Recharts inspects its direct children to find axes and tooltips, so these
// elements are written out in each chart rather than shared via a fragment.
export function TimeSeriesChart({
  rows,
  seriesNames,
  variant = 'area',
  valueFormatter = (value) => value.toFixed(2),
  colors,
}: TimeSeriesChartProps) {
  const tooltipFormatter = (value: number | string, name: string): [string, string] => [
    valueFormatter(Number(value)),
    name,
  ];

  if (variant === 'line') {
    return (
      <ResponsiveContainer width="100%" height="100%">
        <LineChart data={rows} margin={{ top: 8, right: 12, bottom: 4, left: 0 }}>
          <CartesianGrid strokeDasharray="3 3" stroke={AXIS_STROKE} vertical={false} />
          <XAxis
            dataKey="t"
            type="number"
            domain={['dataMin', 'dataMax']}
            scale="time"
            tickFormatter={formatClockTime}
            tick={AXIS_STYLE}
            stroke={AXIS_STROKE}
            minTickGap={40}
          />
          <YAxis tickFormatter={valueFormatter} tick={AXIS_STYLE} stroke={AXIS_STROKE} width={56} />
          <Tooltip
            labelFormatter={(label) => formatClockTime(Number(label))}
            formatter={tooltipFormatter}
            contentStyle={TOOLTIP_STYLE}
          />
          {seriesNames.length > 1 && <Legend wrapperStyle={{ fontSize: 11 }} />}
          {seriesNames.map((name, index) => (
            <Line
              key={name}
              type="monotone"
              dataKey={name}
              stroke={colors?.[name] ?? colorAt(index)}
              strokeWidth={2}
              dot={false}
              isAnimationActive={false}
            />
          ))}
        </LineChart>
      </ResponsiveContainer>
    );
  }

  return (
    <ResponsiveContainer width="100%" height="100%">
      <AreaChart data={rows} margin={{ top: 8, right: 12, bottom: 4, left: 0 }}>
        <defs>
          {seriesNames.map((name, index) => (
            <linearGradient key={name} id={`fill-${slug(name)}`} x1="0" y1="0" x2="0" y2="1">
              <stop offset="0%" stopColor={colors?.[name] ?? colorAt(index)} stopOpacity={0.35} />
              <stop offset="100%" stopColor={colors?.[name] ?? colorAt(index)} stopOpacity={0.02} />
            </linearGradient>
          ))}
        </defs>
        <CartesianGrid strokeDasharray="3 3" stroke={AXIS_STROKE} vertical={false} />
        <XAxis
          dataKey="t"
          type="number"
          domain={['dataMin', 'dataMax']}
          scale="time"
          tickFormatter={formatClockTime}
          tick={AXIS_STYLE}
          stroke={AXIS_STROKE}
          minTickGap={40}
        />
        <YAxis tickFormatter={valueFormatter} tick={AXIS_STYLE} stroke={AXIS_STROKE} width={56} />
        <Tooltip
          labelFormatter={(label) => formatClockTime(Number(label))}
          formatter={tooltipFormatter}
          contentStyle={TOOLTIP_STYLE}
        />
        {seriesNames.length > 1 && <Legend wrapperStyle={{ fontSize: 11 }} />}
        {seriesNames.map((name, index) => (
          <Area
            key={name}
            type="monotone"
            dataKey={name}
            stroke={colors?.[name] ?? colorAt(index)}
            strokeWidth={2}
            fill={`url(#fill-${slug(name)})`}
            isAnimationActive={false}
          />
        ))}
      </AreaChart>
    </ResponsiveContainer>
  );
}

function slug(value: string): string {
  return value.replace(/[^a-zA-Z0-9]+/g, '-').toLowerCase();
}
