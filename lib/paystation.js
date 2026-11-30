// PayStation payments via the company's Payments & Credits API (Firebase
// Cloud Functions in project printex-917db). Dispo uses the "direct
// payment" flow: initiatePayment with an INV_ invoice, then verifyPayment
// after PayStation redirects back. The PayStation merchant credentials
// live inside those functions; Dispo never sees them.

const FUNCTIONS_BASE_URL = (
  process.env.PAYSTATION_FUNCTIONS_URL || "https://asia-southeast1-printex-917db.cloudfunctions.net"
).replace(/\/+$/, "");

export const PAYSTATION_MIN_AMOUNT = 10;
const REQUEST_TIMEOUT_MS = 20000;

async function post(fn, body) {
  const res = await fetch(`${FUNCTIONS_BASE_URL}/${fn}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
  });
  const text = await res.text();
  let data;
  try {
    data = JSON.parse(text);
  } catch {
    throw new Error(`PayStation ${fn} returned non-JSON (${res.status}): ${text.slice(0, 200)}`);
  }
  return { status: res.status, data };
}

// One invoice per order. Order ids are unique, so this is unique per attempt.
export function invoiceForOrder(orderId) {
  return `INV_${orderId}`;
}

export async function initiatePayStationPayment({
  invoiceNumber,
  amount,
  reference,
  customerName,
  customerPhone,
  customerEmail,
  callbackUrl,
}) {
  const { status, data } = await post("initiatePayment", {
    invoice_number: invoiceNumber,
    payment_amount: String(amount),
    cust_name: customerName,
    cust_phone: customerPhone,
    cust_email: customerEmail,
    reference,
    callback_url: callbackUrl,
  });

  // Validation errors (e.g. below the ৳10 minimum) come back as HTTP 200.
  if (data.uninstall === "error" || data.status === "error") {
    throw new Error(data.message || "PayStation rejected the payment request");
  }
  const paymentUrl = data.payment_url || data.redirect_url || data.url;
  if (status !== 200 || !paymentUrl) {
    throw new Error(data.message || `PayStation initiatePayment failed (${status})`);
  }
  return { paymentUrl, raw: data };
}

// Asks PayStation whether the payment went through. `verified` is true only
// when PayStation says Success.
export async function verifyPayStationPayment({ trxId, invoiceNumber }) {
  const body = { invoice_number: invoiceNumber };
  if (trxId) body.trxId = trxId;
  const { status, data } = await post("verifyPayment", body);
  if (status !== 200) {
    throw new Error(data.message || `PayStation verifyPayment failed (${status})`);
  }
  return {
    verified: data.verified === true,
    trxStatus: data.trx_status || null,
    transactionId: data.transaction_id || null,
    amount: Number(data.payment_amount),
    method: data.payment_method || null,
  };
}
