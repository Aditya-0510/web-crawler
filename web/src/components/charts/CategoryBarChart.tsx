import {
  Bar,
  BarChart,
  CartesianGrid,
  Legend,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';

import { colorAt } from './chartUtils';
import { formatNumber } from '@/utils/format';

interface CategoryBarChartProps {
  data: Array<Record<string, string | number>>;
  categoryKey: string;
  series: string[];
  stacked?: boolean;
  colors?: Record<string, string>;
  valueFormatter?: (value: number) => string;
  layout?: 'horizontal' | 'vertical';
}

const axisStyle = { fontSize: 11, fill: '#5b6472' } as const;

// Axes are rendered as direct children (never inside a fragment) because
// Recharts locates them by inspecting its immediate children.
export function CategoryBarChart({
  data,
  categoryKey,
  series,
  stacked = false,
  colors,
  valueFormatter = formatNumber,
  layout = 'horizontal',
}: CategoryBarChartProps) {
  const vertical = layout === 'vertical';

  return (
    <ResponsiveContainer width="100%" height="100%">
      <BarChart
        data={data}
        layout={layout}
        margin={{ top: 8, right: 12, bottom: 4, left: vertical ? 8 : 0 }}
      >
        <CartesianGrid
          strokeDasharray="3 3"
          stroke="#e3e6ec"
          vertical={vertical}
          horizontal={!vertical}
        />
        {vertical && (
          <XAxis type="number" tickFormatter={valueFormatter} tick={axisStyle} stroke="#e3e6ec" />
        )}
        {vertical && (
          <YAxis
            type="category"
            dataKey={categoryKey}
            tick={axisStyle}
            stroke="#e3e6ec"
            width={140}
          />
        )}
        {!vertical && <XAxis dataKey={categoryKey} tick={axisStyle} stroke="#e3e6ec" />}
        {!vertical && (
          <YAxis tickFormatter={valueFormatter} tick={axisStyle} stroke="#e3e6ec" width={56} />
        )}
        <Tooltip
          formatter={(value: number | string, name: string): [string, string] => [
            valueFormatter(Number(value)),
            name,
          ]}
          cursor={{ fill: '#eef0f4' }}
          contentStyle={{ borderRadius: 8, border: '1px solid #e3e6ec', fontSize: 12 }}
        />
        {series.length > 1 && <Legend wrapperStyle={{ fontSize: 11 }} />}
        {series.map((name, index) => (
          <Bar
            key={name}
            dataKey={name}
            stackId={stacked ? 'stack' : undefined}
            fill={colors?.[name] ?? colorAt(index)}
            radius={stacked ? 0 : 4}
            isAnimationActive={false}
          />
        ))}
      </BarChart>
    </ResponsiveContainer>
  );
}
