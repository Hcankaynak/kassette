import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// Built files go straight into the Go embed directory.
export default defineConfig({
  plugins: [react()],
  build: { outDir: "../internal/web/dist", emptyOutDir: true },
  server: {
    port: 5173,
    proxy: { "/api": "http://localhost:8080", "/healthz": "http://localhost:8080" },
  },
});
