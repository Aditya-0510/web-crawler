import { Cell, Legend, Pie, PieChart, ResponsiveContainer, Tooltip } from 'recharts';

import { colorAt, SEMANTIC_COLORS } from './chartUtils';
import { formatNumber } from '@/utils/format';

export interface DistributionSlice {
  name: string;
  value: number;
}

interface DistributionChartProps {
  data: DistributionSlice[];
  /** Uses the status-class palette (2xx green, 5xx red, …) when true. */
  semantic?: boolean;
}

export function DistributionChart({ data, semantic = false }: DistributionChartProps) {
  return (
    <ResponsiveContainer width="100%" height="100%">
      <PieChart>
        <Pie
          data={data}
          dataKey="value"
          nameKey="name"
          innerRadius="52%"
          outerRadius="80%"
          paddingAngle={2}
          isAnimationActive={false}
        >
          {data.map((slice, index) => (
            <Cell
              key={slice.name}
              fill={(semantic ? SEMANTIC_COLORS[slice.name] : undefined) ?? colorAt(index)}
            />
          ))}
        </Pie>
        <Tooltip
          formatter={(value: number | string, name: string) =>
            [formatNumber(Number(value)), name] as [string, string]
          }
          contentStyle={{
            borderRadius: 8,
            border: '1px solid #e3e6ec',
            fontSize: 12,
          }}
        />
        <Legend wrapperStyle={{ fontSize: 11 }} />
      </PieChart>
    </ResponsiveContainer>
  );
}
