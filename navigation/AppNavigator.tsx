import React from 'react';
import { createBottomTabNavigator } from '@react-navigation/bottom-tabs';
import DashboardScreen from '../screens/DashboardScreen';
import MarketScreen from '../screens/MarketScreen';
import OrderFlowScreen from '../screens/OrderFlowScreen';
import IntelligenceScreen from '../screens/IntelligenceScreen';
import ProfileScreen from '../screens/ProfileScreen';
import { colors } from '../constants/theme';

export type RootTabParamList = {
  Dashboard: undefined;
  Market: undefined;
  OrderFlow: undefined;
  Intelligence: undefined;
  Profile: undefined;
};

const Tab = createBottomTabNavigator<RootTabParamList>();

export default function AppNavigator() {
  return (
    <Tab.Navigator
      screenOptions={{
        headerShown: false,
        tabBarStyle: {
          backgroundColor: colors.cardAlt,
          borderTopColor: colors.border,
          height: 66,
          paddingBottom: 18,
          paddingTop: 18,
        },
        tabBarActiveTintColor: colors.accent,
        tabBarInactiveTintColor: colors.muted,
      }}
    >
      <Tab.Screen name="Dashboard" component={DashboardScreen} />
      <Tab.Screen name="Market" component={MarketScreen} />
      <Tab.Screen name="OrderFlow" component={OrderFlowScreen} options={{ title: 'Order Flow' }} />
      <Tab.Screen name="Intelligence" component={IntelligenceScreen} />
      <Tab.Screen name="Profile" component={ProfileScreen} />
    </Tab.Navigator>
  );
}
