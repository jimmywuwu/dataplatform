import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// In dev, /api is proxied to the Go platform API (override with API_URL).
export default defineConfig({
  plugins: [react()],
  server: { port: 15173, proxy: { "/api": process.env.API_URL ?? "http://127.0.0.1:18080" } },
});
