import React from 'react';
import SectionCard from './SectionCard';
import MetricRow from './MetricRow';
import { colors } from '../constants/theme';

type Props = {
  buyVolume: number;
  sellVolume: number;
  delta: number;
};

export default function DeltaFlow({ buyVolume, sellVolume, delta }: Props) {
  return (
    <SectionCard title="Delta Flow" subtitle="Prototype data block">
      <MetricRow label="Buy Volume" value={`${buyVolume.toFixed(2)} BTC`} valueColor={colors.green} />
      <MetricRow label="Sell Volume" value={`${sellVolume.toFixed(2)} BTC`} valueColor={colors.red} />
      <MetricRow
        label="Delta"
        value={`${delta.toFixed(2)} BTC`}
        valueColor={delta >= 0 ? colors.green : colors.red}
      />
    </SectionCard>
  );
}
