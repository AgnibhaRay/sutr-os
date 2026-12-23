import type { NextConfig } from "next";

const GO_API_ORIGIN = process.env.KEDON_API_URL || "http://127.0.0.1:8080";

const nextConfig: NextConfig = {
  async rewrites() {
    return [
      {
        source: "/v1/:path*",
        destination: `${GO_API_ORIGIN}/v1/:path*`,
      },
      {
        source: "/healthz",
        destination: `${GO_API_ORIGIN}/healthz`,
      },
    ];
  },
};

export default nextConfig;
