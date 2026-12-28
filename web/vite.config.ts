import react from "@vitejs/plugin-react";
import { defineConfig, loadEnv, type ProxyOptions } from "vite";

const LONGEST_SILENCE = 3_000;

export default defineConfig(({ mode }) => {
  const { VIDEO_GATEWAY = "http://127.0.0.1:8080" } = loadEnv(mode, ".", "VIDEO_");
  return {
    plugins: [react()],
    server: {
      port: 5173,
      strictPort: true,
      proxy: { "/v1": { target: VIDEO_GATEWAY, configure: closeWithGateway } },
    },
  };
});

/**
 * If a gateway dies in the middle of a video, the proxy would leave the browser waiting forever.
 * Once its connection closes, the browser asks again and reaches another gateway.
 */
const closeWithGateway: ProxyOptions["configure"] = (proxy) => {
  proxy.on("proxyReq", (request, { method }, response) => {
    if (method !== "GET") return;

    let lastSign = Date.now();
    const noteSign = () => {
      lastSign = Date.now();
    };
    // A dead machine closes nothing. A browser that takes no more data is silent for good reason.
    const watch = setInterval(() => {
      const isWaiting = !response.writableNeedDrain;
      if (isWaiting && Date.now() - lastSign > LONGEST_SILENCE) response.destroy();
    }, 500);
    response.on("drain", noteSign);
    response.on("close", () => clearInterval(watch));

    request.on("response", (upstream) => {
      upstream.on("data", noteSign);
      upstream.on("close", () => {
        if (!upstream.complete) response.destroy();
      });
    });
  });
};
