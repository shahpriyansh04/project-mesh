import react from "@vitejs/plugin-react";
import { defineConfig } from "vitest/config";

// "npm run dev" forwards the API to a node or to internal/control/devserver.
const node = "http://127.0.0.1:8081";

export default defineConfig({
  plugins: [react()],
  build: {
    outDir: "../internal/control/dist",
    emptyOutDir: true,
    // The node's Content-Security-Policy allows no inline scripts.
    modulePreload: { polyfill: false },
    assetsInlineLimit: 0,
  },
  server: {
    proxy: {
      "/api": {
        target: node,
        changeOrigin: true,
        ws: true,
        headers: { origin: node },
      },
    },
  },
  test: { environment: "jsdom" },
});
