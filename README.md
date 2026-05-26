# spatial-review-demo

Minimal TypeScript service with Docker containerization.

## Features

- `GET /health` returns service health
- `GET /version` returns container/app version metadata

## Local run

```bash
npm install
npm run build
npm start
```

Test endpoint:

```bash
curl http://localhost:3000/version
```

## Docker run

Build image:

```bash
docker build -t spatial-review-demo:latest .
```

Run container:

```bash
docker run --rm -p 3000:3000 -e SERVICE_VERSION=1.0.0 spatial-review-demo:latest
```

Test endpoint:

```bash
curl http://localhost:3000/version
```
