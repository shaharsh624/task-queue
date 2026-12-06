import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// Dev server on 5173 (the API's default CORS origin). The dashboard
// talks to the API directly via VITE_API_URL, not through a proxy, so
// what you see in dev is the same cross-origin setup as a real deploy.
export default defineConfig({
  plugins: [react()],
  server: { port: 5173, strictPort: true },
});
