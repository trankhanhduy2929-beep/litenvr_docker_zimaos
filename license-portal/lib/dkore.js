import crypto from "node:crypto";

import { query } from "./db.js";
import { markOrderPaid } from "./orders.js";
import { getPlan } from "./plans.js";

const PAYLOAD_MAX_AGE_MS = 30 * 60 * 1000;
const EMAIL_PATTERN = /^[^\s@]+@[^\s@]+\.[^\s@]{2,}$/;
const SERVICE_ID = "litenvr";

const PLAN_MAP = {
  "7d": "weekly",
  weekly: "weekly",
  lifetime: "lifetime",
};

export class DkoreIntegrationError extends Error {
  constructor(code, message, status = 400) {
    super(message);
    this.name = "DkoreIntegrationError";
    this.code = code;
    this.status = status;
  }
}

function secret() {
  const value = process.env.DKORE_LITENVR_SECRET?.trim();
  if (!value) {
    throw new DkoreIntegrationError(
      "integration_not_configured",
      "Cổng LiteNVR chưa được cấu hình kết nối DKore.",
      503,
    );
  }
  return value;
}

function sameSignature(expected, received) {
  const left = Buffer.from(expected, "utf8");
  const right = Buffer.from(received, "utf8");
  return left.length === right.length && crypto.timingSafeEqual(left, right);
}

function fresh(value) {
  if (typeof value !== "string") return false;
  const time = new Date(value).getTime();
  return Number.isFinite(time) && Math.abs(Date.now() - time) <= PAYLOAD_MAX_AGE_MS;
}

function emailValue(value) {
  const email = typeof value === "string" ? value.trim().toLowerCase() : "";
  if (!email || email.length > 255 || !EMAIL_PATTERN.test(email)) {
    throw new DkoreIntegrationError("invalid_email", "Email khách hàng không hợp lệ.", 400);
  }
  return email;
}

function planValue(value) {
  const planId = typeof value === "string" ? value : "";
  const legacyPlan = PLAN_MAP[planId];
  if (!legacyPlan) {
    throw new DkoreIntegrationError("invalid_plan", "Gói license không hợp lệ.", 400);
  }
  return legacyPlan;
}

export async function verifyDkoreRequest(request, expectedEvent) {
  const value = secret();
  const signature = request.headers.get("x-dkore-signature")?.trim() || "";
  if (!/^[a-f0-9]{64}$/i.test(signature)) {
    throw new DkoreIntegrationError("invalid_signature", "Chữ ký yêu cầu không hợp lệ.", 401);
  }
  const raw = await request.text();
  if (!raw || raw.length > 64 * 1024) {
    throw new DkoreIntegrationError("invalid_payload", "Dữ liệu yêu cầu không hợp lệ.", 400);
  }
  const expected = crypto.createHmac("sha256", value).update(raw).digest("hex");
  if (!sameSignature(expected, signature.toLowerCase())) {
    throw new DkoreIntegrationError("invalid_signature", "Chữ ký yêu cầu không hợp lệ.", 401);
  }
  let payload;
  try {
    payload = JSON.parse(raw);
  } catch {
    throw new DkoreIntegrationError("invalid_json", "Dữ liệu yêu cầu không hợp lệ.", 400);
  }
  if (!payload || typeof payload !== "object" || Array.isArray(payload)) {
    throw new DkoreIntegrationError("invalid_payload", "Dữ liệu yêu cầu không hợp lệ.", 400);
  }
  if (payload.event !== expectedEvent) {
    throw new DkoreIntegrationError("invalid_event", "Loại yêu cầu không hợp lệ.", 400);
  }
  const serviceId = payload.serviceId ?? payload.order?.serviceId;
  if (serviceId !== SERVICE_ID) {
    throw new DkoreIntegrationError("invalid_service", "Yêu cầu không thuộc LiteNVR.", 400);
  }
  if (!fresh(payload.sentAt)) {
    throw new DkoreIntegrationError("stale_request", "Yêu cầu đã hết hiệu lực.", 401);
  }
  return payload;
}

async function findAccount(emailRaw) {
  const email = emailValue(emailRaw);
  const rows = await query(
    "SELECT id, email, phone, role, status FROM accounts WHERE email = ? LIMIT 1",
    [email],
  );
  const account = rows[0];
  if (!account || account.status !== "active") {
    throw new DkoreIntegrationError(
      "account_not_found",
      "Chưa có tài khoản LiteNVR đang hoạt động với email này.",
      404,
    );
  }
  return { ...account, email };
}

function findPlan(planId, amountValue) {
  const plan = getPlan(planId);
  if (!plan || plan.id === "trial" || !Number.isFinite(plan.price) || plan.price <= 0) {
    throw new DkoreIntegrationError("invalid_plan", "Gói license không hợp lệ.", 400);
  }
  const amount = Number(amountValue);
  if (!Number.isSafeInteger(amount) || amount !== plan.price) {
    throw new DkoreIntegrationError("invalid_amount", "Số tiền gói không hợp lệ.", 400);
  }
  return { plan, amount };
}

async function findOrder(orderCode) {
  const rows = await query(
    "SELECT order_code, plan, amount, email, account_id, status, license_key FROM orders WHERE order_code = ? LIMIT 1",
    [orderCode],
  );
  return rows[0] || null;
}

function orderMatches(order, account, plan, amount) {
  return Number(order.account_id) === Number(account.id)
    && order.plan === plan.id
    && Number(order.amount) === amount
    && String(order.email || "").toLowerCase() === account.email;
}

export async function preflightDkore(payload) {
  const planId = planValue(payload.planId);
  const { plan, amount } = findPlan(planId, payload.amountVnd);
  const account = await findAccount(payload.customerEmail);
  return { ok: true, email: account.email, plan: plan.id, amount };
}

export async function fulfillDkore(payload) {
  const data = payload.order;
  if (!data || typeof data !== "object" || Array.isArray(data)) {
    throw new DkoreIntegrationError("invalid_order", "Thông tin đơn hàng không hợp lệ.", 400);
  }
  const orderCodeValue = Number(data.orderCode);
  if (!Number.isSafeInteger(orderCodeValue) || orderCodeValue <= 0) {
    throw new DkoreIntegrationError("invalid_order_code", "Mã đơn hàng không hợp lệ.", 400);
  }
  const orderCode = String(orderCodeValue);
  const planId = planValue(data.planId);
  const { plan, amount } = findPlan(planId, data.amountVnd);
  const paymentLinkId = typeof data.paymentLinkId === "string"
    ? data.paymentLinkId.trim()
    : "";
  if (!paymentLinkId || paymentLinkId.length > 200) {
    throw new DkoreIntegrationError("invalid_payment_link", "Mã thanh toán không hợp lệ.", 400);
  }
  const account = await findAccount(data.customerEmail);

  let order = await findOrder(orderCode);
  if (order) {
    if (!orderMatches(order, account, plan, amount)) {
      throw new DkoreIntegrationError("order_code_conflict", "Mã đơn đã dùng cho giao dịch khác.", 409);
    }
    if (order.status === "cancelled") {
      throw new DkoreIntegrationError("order_not_payable", "Đơn hàng đã bị hủy.", 409);
    }
  } else {
    try {
      await query(
        `INSERT INTO orders (order_code, plan, amount, email, account_id, status, provider)
         VALUES (?, ?, ?, ?, ?, 'pending', 'dkore')`,
        [orderCode, plan.id, amount, account.email, account.id],
      );
    } catch (error) {
      order = await findOrder(orderCode);
      if (!order && !/unique|duplicate|constraint/i.test(String(error?.message || ""))) {
        throw error;
      }
    }
    order = await findOrder(orderCode);
    if (!order) {
      throw new DkoreIntegrationError("order_create_failed", "Không tạo được đơn hàng.", 500);
    }
    if (!orderMatches(order, account, plan, amount)) {
      throw new DkoreIntegrationError("order_code_conflict", "Mã đơn đã dùng cho giao dịch khác.", 409);
    }
  }

  let settled;
  try {
    settled = await markOrderPaid(orderCode, "DKore order");
  } catch (error) {
    throw new DkoreIntegrationError(
      "fulfillment_failed",
      error instanceof Error ? error.message : "Không cấp được license.",
      500,
    );
  }
  if (!settled.licenseKey) {
    throw new DkoreIntegrationError(
      "fulfillment_failed",
      settled.status === "amount_mismatch" ? "Số tiền không khớp." : "Không cấp được license.",
      settled.status === "amount_mismatch" ? 409 : 500,
    );
  }
  return {
    ok: true,
    ref: settled.licenseKey,
    licenseKey: settled.licenseKey,
    alreadyProcessed: settled.status === "duplicate",
  };
}

export function dkoreErrorResponse(error) {
  if (error instanceof DkoreIntegrationError) {
    return Response.json(
      { error: error.code, message: error.message },
      { status: error.status, headers: { "Cache-Control": "no-store" } },
    );
  }
  console.error("DKore LiteNVR integration failed", {
    error: error instanceof Error ? error.message : "unknown",
  });
  return Response.json(
    { error: "integration_failed", message: "Không xử lý được yêu cầu từ DKore." },
    { status: 500, headers: { "Cache-Control": "no-store" } },
  );
}
