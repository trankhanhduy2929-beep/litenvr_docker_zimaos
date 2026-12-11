import { dkoreErrorResponse, preflightDkore, verifyDkoreRequest } from "../../../../../lib/dkore.js";

export const runtime = "nodejs";
export const dynamic = "force-dynamic";

export async function POST(request) {
  try {
    const payload = await verifyDkoreRequest(request, "dkore.checkout.preflight");
    const result = await preflightDkore(payload);
    return Response.json(result, { headers: { "Cache-Control": "no-store" } });
  } catch (error) {
    return dkoreErrorResponse(error);
  }
}
