import config from "config";
import { OrderEvents, PaymentMode } from "../types";

interface OrderNotificationData {
  _id?: unknown;
  paymentMode?: unknown;
}

interface OrderNotification {
  event_type?: unknown;
  data?: OrderNotificationData;
}

const escapeHtml = (value: string): string =>
  value
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");

const safeOrderId = (order: OrderNotification): string => {
  const raw = order?.data?._id;
  if (typeof raw !== "string") return "unknown";
  const trimmed = raw.trim();
  return /^[A-Za-z0-9_-]{1,128}$/.test(trimmed) ? trimmed : "unknown";
};

export const handleOrderText = (order: OrderNotification) => {
  if (
    order?.event_type === OrderEvents.ORDER_CREATE &&
    order?.data?.paymentMode === PaymentMode.CASH
  ) {
    return `Thank you for your order.\n Your order id is: ${safeOrderId(order)}`;
  }
  return "Thank you for your order.";
};

export const handleOrderHtml = (order: OrderNotification) => {
  const orderId = safeOrderId(order);
  const clientUrl = String(config.get("frontend.clientUI")).replace(/\/+$/, "");
  const href = `${clientUrl}/order/${encodeURIComponent(orderId)}`;
  return `
    <h3>Thank you for your order.</h3>
    <div>Your order id: <a href="${escapeHtml(href)}">${escapeHtml(orderId)}</a></div>`;
};
