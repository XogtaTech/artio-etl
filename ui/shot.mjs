import { chromium } from "playwright";
const b = await chromium.launch();
const pg = await b.newPage({ viewport: { width: 1400, height: 900 } });
await pg.route("**/api/**", (r) => r.fulfill({ json: { pipelines: [] } }));
await pg.goto("http://localhost:5173/", { waitUntil: "networkidle" });
await pg.screenshot({ path: process.env.SHOT ?? "etl-ui.png" });
console.log("switch link:", await pg.locator(".tool-switch").count());
await b.close();
