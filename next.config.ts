import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  /* config options here */
  reactCompiler: true,
  // Ships the one-turn worker (npm run worker:bundle) with standalone builds, so
  // a host's cron can run it. Matches nothing when the bundle was not built.
  outputFileTracingIncludes: {
    "/api/health": ["./worker-dist/**"],
  },
  turbopack: {
    root: process.cwd(),
  },
};

export default nextConfig;
