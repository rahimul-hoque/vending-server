import { initializeApp, cert, getApps } from "firebase-admin/app";
import { getMessaging } from "firebase-admin/messaging";
import { ObjectId } from "mongodb";
import { db } from "./db.js";

// FCM push notifications. Each phone's FCM token is stored in
// `push_tokens` against the signed-in user; the helpers below look tokens
// up by user and send. Every exported notify* function swallows its own
// errors — a push failure must never break an order or payment flow.

const pushTokensCollection = db.collection("push_tokens");

const INVALID_TOKEN_CODES = new Set([
  "messaging/registration-token-not-registered",
  "messaging/invalid-registration-token",
]);

let messaging = null;
let initAttempted = false;

// FIREBASE_SERVICE_ACCOUNT holds the service-account key JSON from the
// Firebase console (Project settings → Service accounts → Generate new
// private key), either raw or base64-encoded.
function getMessagingClient() {
  if (messaging || initAttempted) return messaging;
  initAttempted = true;

  const raw = process.env.FIREBASE_SERVICE_ACCOUNT;
  if (!raw) {
    console.warn("[push] FIREBASE_SERVICE_ACCOUNT not set, push notifications disabled");
    return null;
  }
  try {
    const json = raw.trim().startsWith("{") ? raw : Buffer.from(raw, "base64").toString("utf8");
    const app = getApps()[0] || initializeApp({ credential: cert(JSON.parse(json)) });
    messaging = getMessaging(app);
  } catch (err) {
    console.error("[push] Failed to initialize Firebase Admin:", err.message);
  }
  return messaging;
}

let indexesEnsured = false;
async function ensureIndexes() {
  if (indexesEnsured) return;
  indexesEnsured = true;
  await Promise.all([
    pushTokensCollection.createIndex({ token: 1 }, { unique: true }),
    pushTokensCollection.createIndex({ userId: 1 }),
  ]).catch((err) => console.error("[push] Index creation failed:", err.message));
}

// Upsert by token: if the same phone signs into a different account, the
// token moves to the new user instead of notifying both.
export async function savePushToken(userId, token, platform) {
  await ensureIndexes();
  await pushTokensCollection.updateOne(
    { token },
    {
      $set: { userId, platform: platform || null, updatedAt: new Date() },
      $setOnInsert: { createdAt: new Date() },
    },
    { upsert: true }
  );
}

export async function removePushToken(userId, token) {
  await pushTokensCollection.deleteOne({ token, userId });
}

export async function sendToUser(userId, { title, body, url, tag }) {
  const client = getMessagingClient();
  if (!client || !userId) return;

  try {
    const docs = await pushTokensCollection.find({ userId: String(userId) }).toArray();
    const tokens = docs.map((d) => d.token);
    if (tokens.length === 0) return;

    const response = await client.sendEachForMulticast({
      tokens,
      notification: { title, body },
      data: url ? { url } : {},
      android: {
        priority: "high",
        notification: { channelId: "orders", ...(tag ? { tag } : {}) },
      },
      apns: { payload: { aps: { sound: "default" } } },
    });

    // Drop tokens FCM says are dead (app uninstalled, data cleared).
    const dead = [];
    response.responses.forEach((r, i) => {
      if (!r.success) {
        const code = r.error?.code;
        if (INVALID_TOKEN_CODES.has(code)) dead.push(tokens[i]);
        else console.error(`[push] Send failed (${code}):`, r.error?.message);
      }
    });
    if (dead.length) await pushTokensCollection.deleteMany({ token: { $in: dead } });
  } catch (err) {
    console.error("[push] sendToUser error:", err);
  }
}

const shortId = (order) => String(order._id).slice(-6);
const orderUrl = (order) => `/shop/checkout?orderId=${order._id}`;

export async function notifyOrderCompleted(order) {
  await sendToUser(order.customerId, {
    title: "Your order is ready",
    body: `Order #${shortId(order)} has been dispensed. Enjoy!`,
    url: orderUrl(order),
    tag: `order-${order._id}`,
  });
}

// Reasons where the customer is already looking at the result on screen
// (they just cancelled or the gateway bounced them back) — no push needed.
const SILENT_FAIL_REASONS = new Set(["payment_cancelled", "payment_failed", "payment_init_failed"]);

// `previousStatus` is the order's status before it was failed. An order
// that never got past payment (abandoned checkout timing out) isn't news
// for anyone, so only orders that were actually queued or dispensing
// trigger notifications.
export async function notifyOrderFailed(order, reason, previousStatus) {
  if (SILENT_FAIL_REASONS.has(reason)) return;
  if (previousStatus !== "pending" && previousStatus !== "dispensing") return;

  await sendToUser(order.customerId, {
    title: "Order couldn't be dispensed",
    body: `Something went wrong with order #${shortId(order)} at the machine. Undispensed items were returned to stock.`,
    url: orderUrl(order),
    tag: `order-${order._id}`,
  });

  try {
    const device = await db.collection("devices").findOne(
      { _id: new ObjectId(order.deviceId) },
      { projection: { ownerId: 1, name: 1 } }
    );
    if (device?.ownerId) {
      const why = reason === "timeout" ? "the machine stopped responding" : reason.replace(/_/g, " ");
      await sendToUser(device.ownerId, {
        title: `Dispense failed on ${device.name || "your machine"}`,
        body: `Order #${shortId(order)} failed: ${why}.`,
        url: "/owner/orders",
        tag: `owner-order-${order._id}`,
      });
    }
  } catch (err) {
    console.error("[push] Owner notify error:", err);
  }
}
