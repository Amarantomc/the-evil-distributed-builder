import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// En desarrollo el front corre en :5173 y reenvia /api al backend: mismo origen,
// asi que el navegador nunca hace peticiones cross-origin y no hace falta CORS.
export default defineConfig({
  plugins: [react()],
  server: { proxy: { "/api": process.env.CI_API ?? "http://localhost:8000" } },
});
