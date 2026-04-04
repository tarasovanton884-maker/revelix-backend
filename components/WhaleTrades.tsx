import React from 'react';
import { StyleSheet, Text, View } from 'react-native';
import SectionCard from './SectionCard';
import { colors } from '../constants/theme';

type Whale = {
  price: number;
  volume: number;
  side: 'BUY' | 'SELL';
};

type Props = {
  whales: Whale[];
};

export default function WhaleTrades({ whales }: Props) {
  return (
    <SectionCard title="Whale Trades" subtitle="Large example prints">
      {whales.length === 0 ? (
        <Text style={styles.empty}>No whale trades yet</Text>
      ) : (
        whales.map((trade, index) => (
          <View key={`${trade.price}-${index}`} style={styles.row}>
            <Text style={[styles.side, trade.side === 'BUY' ? styles.buy : styles.sell]}>{trade.side}</Text>
            <Text style={styles.value}>{trade.volume} BTC</Text>
            <Text style={styles.price}>@ {trade.price}</Text>
          </View>
        ))
      )}
    </SectionCard>
  );
}

const styles = StyleSheet.create({
  row: {
    flexDirection: 'row',
    justifyContent: 'space-between',
    marginBottom: 10,
  },
  side: { fontWeight: '700' },
  buy: { color: colors.green },
  sell: { color: colors.red },
  value: { color: colors.text },
  price: { color: colors.muted },
  empty: { color: colors.muted },
});
