import { NextRequest } from "next/server";

export const dynamic = "force-dynamic";
export const runtime = "nodejs";

const GO_API_ORIGIN = process.env.KEDON_API_URL || "http://127.0.0.1:8080";
const DEFAULT_TENANT = "11111111-1111-1111-1111-111111111111";

export async function GET(req: NextRequest) {
  const tenant = req.nextUrl.searchParams.get("tenant") || DEFAULT_TENANT;
  const auth = req.headers.get("authorization");
  const upstreamHeaders: Record<string, string> = {
    Accept: "text/event-stream",
  };
  if (auth) upstreamHeaders.Authorization = auth;

  const upstream = await fetch(
    `${GO_API_ORIGIN}/v1/tenants/${encodeURIComponent(tenant)}/live-stream`,
    {
      headers: upstreamHeaders,
      cache: "no-store",
      signal: req.signal,
    }
  );

  if (!upstream.ok || !upstream.body) {
    return new Response(
      JSON.stringify({ error: `Upstream SSE error (${upstream.status})` }),
      {
        status: upstream.status || 502,
        headers: { "Content-Type": "application/json" },
      }
    );
  }

  return new Response(upstream.body, {
    status: 200,
    headers: {
      "Content-Type": "text/event-stream; charset=utf-8",
      "Cache-Control": "no-cache, no-transform",
      Connection: "keep-alive",
      "X-Accel-Buffering": "no",
    },
  });
}
