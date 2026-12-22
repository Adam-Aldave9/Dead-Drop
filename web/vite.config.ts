import react from "@vitejs/plugin-react";
import { defineConfig, loadEnv } from "vite";

export default defineConfig(({ mode }) => {
  const { REEL_GATEWAY = "http://127.0.0.1:8080" } = loadEnv(mode, ".", "REEL_");
  return {
    plugins: [react()],
    server: {
      port: 5173,
      strictPort: true,
      proxy: { "/v1": REEL_GATEWAY },
    },
  };
});
