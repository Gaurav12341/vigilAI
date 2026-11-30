import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  output: "standalone",
  poweredByHeader: false,
  // Native / Node-only server packages: load them from node_modules at runtime, don't bundle.
  serverExternalPackages: ["@confluentinc/kafka-javascript", "pg"],
};

export default nextConfig;
