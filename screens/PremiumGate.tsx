import React from "react";
import { View, Text, StyleSheet, TouchableOpacity } from "react-native";

type PremiumGateProps = {
  hasAccess: boolean;
  children: React.ReactNode;
  onPress?: () => void;
  title?: string;
  subtitle?: string;
  bullets?: string[];
  buttonText?: string;
};

export default function PremiumGate({
  hasAccess,
  children,
  onPress,
  title = "Unlock Pro",
  subtitle = "Unlock deeper investor guidance and premium analysis.",
  bullets = [
    "Clear positioning guidance",
    "Deeper market context",
    "Smarter entry timing",
    "Better risk awareness",
  ],
  buttonText = "Activate Subscription",
}: PremiumGateProps) {
  if (hasAccess) {
    return <>{children}</>;
  }

  return (
    <View style={styles.card}>
      <Text style={styles.title}>{title}</Text>
      <Text style={styles.text}>{subtitle}</Text>

      <View style={styles.bulletsWrap}>
        {bullets.map((item, index) => (
          <Text key={`${item}-${index}`} style={styles.bullet}>
            • {item}
          </Text>
        ))}
      </View>

      <TouchableOpacity activeOpacity={0.86} style={styles.button} onPress={onPress}>
        <Text style={styles.buttonText}>{buttonText}</Text>
      </TouchableOpacity>
    </View>
  );
}

const styles = StyleSheet.create({
  card: {
    backgroundColor: "#0d1728",
    borderRadius: 15,
    padding: 15,
    marginBottom: 12,
    borderWidth: 1,
    borderColor: "#182338",
  },
  title: {
    color: "#ffffff",
    fontSize: 16,
    fontWeight: "800",
    marginBottom: 8,
  },
  text: {
    color: "#94a3b8",
    fontSize: 12,
    lineHeight: 18,
    marginBottom: 12,
  },
  bulletsWrap: {
    marginBottom: 12,
  },
  bullet: {
    color: "#d7dfed",
    fontSize: 12,
    lineHeight: 18,
    marginBottom: 4,
  },
  button: {
    alignSelf: "flex-start",
    backgroundColor: "rgba(0,208,156,0.14)",
    borderRadius: 999,
    paddingHorizontal: 14,
    paddingVertical: 9,
  },
  buttonText: {
    color: "#00d09c",
    fontSize: 12,
    fontWeight: "800",
  },
});
