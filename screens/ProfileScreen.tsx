import React, { useState } from "react";
import {
  View,
  Text,
  StyleSheet,
  TextInput,
  TouchableOpacity,
  ScrollView,
  Switch,
} from "react-native";
import { SafeAreaView } from "react-native-safe-area-context";

export default function ProfileScreen() {
  const [promo, setPromo] = useState("");
  const [status, setStatus] = useState("Free");
  const [notif, setNotif] = useState(true);
  const [message, setMessage] = useState("");

  const applyPromo = () => {
    const normalized = promo.trim().toUpperCase();

    if (normalized === "FREEVIP") {
      setStatus("Pro");
      setMessage("Promo applied: Full access unlocked");
    } else if (normalized === "HALF50") {
      setMessage("Promo applied: 50% discount available");
    } else if (!normalized) {
      setMessage("Enter a promo code first");
    } else {
      setMessage("Invalid promo code");
    }
  };

  const getStatusColor = (value: string) => {
    if (value === "Pro") return "#00d09c";
    return "#f5b942";
  };

  return (
    <SafeAreaView style={styles.safe} edges={["top", "left", "right", "bottom"]}>
      <ScrollView contentContainerStyle={styles.container}>
        <Text style={styles.title}>Profile</Text>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Account</Text>
          <View
            style={[
              styles.statusPill,
              { backgroundColor: `${getStatusColor(status)}22` },
            ]}
          >
            <Text style={[styles.statusText, { color: getStatusColor(status) }]}>
              {status}
            </Text>
          </View>
          <Text style={styles.sub}>User ID: 48291</Text>
        </View>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Subscription</Text>
          <Text style={styles.text}>Current Plan: {status}</Text>
          <Text style={styles.helpText}>
            Activate premium access to unlock the full investor dashboard experience.
          </Text>

          <TouchableOpacity activeOpacity={0.86} style={styles.actionPill}>
            <Text style={styles.actionPillText}>Activate Subscription</Text>
          </TouchableOpacity>
        </View>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Promo Code</Text>

          <TextInput
            style={styles.input}
            placeholder="Enter code"
            placeholderTextColor="#6b7a96"
            value={promo}
            onChangeText={setPromo}
            autoCapitalize="characters"
          />

          <TouchableOpacity activeOpacity={0.86} style={styles.actionPill} onPress={applyPromo}>
            <Text style={styles.actionPillText}>Apply</Text>
          </TouchableOpacity>

          {message ? <Text style={styles.message}>{message}</Text> : null}
        </View>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Notifications</Text>

          <View style={styles.row}>
            <View style={styles.rowTextWrap}>
              <Text style={styles.text}>Signal Alerts</Text>
              <Text style={styles.sub}>Receive updates when the investor signal changes.</Text>
            </View>
            <Switch value={notif} onValueChange={setNotif} />
          </View>
        </View>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Signal History</Text>
          <Text style={styles.sub}>No history yet</Text>
        </View>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Data Sources</Text>
          <Text style={styles.sub}>Market data: Binance, CoinGecko</Text>
          <Text style={styles.sub}>Sentiment data: Alternative.me</Text>
        </View>

        <View style={styles.card}>
          <Text style={styles.cardTitle}>Disclaimer</Text>
          <Text style={styles.sub}>
            Revelix is an analytics and educational tool, not a financial advisor.
          </Text>
          <Text style={styles.sub}>
            Nothing in the app is financial, investment, tax, or legal advice.
          </Text>
          <Text style={styles.sub}>
            Always do your own research before making investment decisions.
          </Text>
          <Text style={styles.sub}>
            Past performance does not guarantee future results.
          </Text>
        </View>
      </ScrollView>
    </SafeAreaView>
  );
}

const styles = StyleSheet.create({
  safe: {
    flex: 1,
    backgroundColor: "#07111f",
  },
  container: {
    padding: 16,
    paddingTop: 10,
    paddingBottom: 120,
  },
  title: {
    color: "#ffffff",
    fontSize: 24,
    fontWeight: "800",
    marginBottom: 16,
    letterSpacing: 0.1,
  },
  card: {
    backgroundColor: "#0d1728",
    padding: 15,
    borderRadius: 15,
    marginBottom: 12,
    borderWidth: 1,
    borderColor: "#182338",
  },
  cardTitle: {
    color: "#ffffff",
    fontSize: 16,
    fontWeight: "800",
    marginBottom: 10,
  },
  text: {
    color: "#ffffff",
    fontSize: 14,
    fontWeight: "600",
  },
  sub: {
    color: "#94a3b8",
    fontSize: 12,
    lineHeight: 17,
    marginTop: 6,
  },
  helpText: {
    color: "#94a3b8",
    fontSize: 11,
    lineHeight: 16,
    marginTop: 8,
    marginBottom: 12,
  },
  input: {
    backgroundColor: "#101b2d",
    color: "#ffffff",
    paddingHorizontal: 12,
    paddingVertical: 12,
    borderRadius: 12,
    marginBottom: 12,
    borderWidth: 1,
    borderColor: "#182338",
    fontSize: 13,
  },
  actionPill: {
    alignSelf: "flex-start",
    backgroundColor: "rgba(0,208,156,0.14)",
    borderRadius: 999,
    paddingHorizontal: 14,
    paddingVertical: 9,
  },
  actionPillText: {
    color: "#00d09c",
    fontSize: 12,
    fontWeight: "800",
  },
  statusPill: {
    alignSelf: "flex-start",
    borderRadius: 999,
    paddingHorizontal: 12,
    paddingVertical: 8,
    marginBottom: 6,
  },
  statusText: {
    fontSize: 11,
    fontWeight: "800",
  },
  message: {
    marginTop: 10,
    color: "#f5b942",
    fontSize: 12,
    lineHeight: 18,
  },
  row: {
    flexDirection: "row",
    justifyContent: "space-between",
    alignItems: "center",
  },
  rowTextWrap: {
    flex: 1,
    paddingRight: 12,
  },
});
