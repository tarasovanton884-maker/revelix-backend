import React from 'react';
import SectionCard from './SectionCard';
import MetricRow from './MetricRow';
import { colors } from '../constants/theme';

type Props = {
  support: number;
  resistance: number;
};

export default function LiquidityLevels({ support, resistance }: Props) {
  return (
    <SectionCard title="Liquidity Levels" subtitle="Prototype liquidity snapshot">
      <MetricRow label="Support" value={`${support.toFixed(0)}`} valueColor={colors.green} />
      <MetricRow label="Resistance" value={`${resistance.toFixed(0)}`} valueColor={colors.red} />
    </SectionCard>
  );
}
