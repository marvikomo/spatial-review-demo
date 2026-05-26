import express from "express";

const app = express();
const port = Number(process.env.PORT ?? 3000);
const serviceVersion = process.env.SERVICE_VERSION ?? "0.1.0";

app.get("/health", (_req, res) => {
  res.status(200).json({ status: "ok" });
});

app.get("/version", (_req, res) => {
  res.status(200).json({
    name: "spatial-review-demo",
    version: serviceVersion,
    runtime: process.version,
    timestamp: new Date().toISOString()
  });
});

app.listen(port, () => {
  console.log(`Service listening on http://localhost:${port}`);
});
