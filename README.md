# railway-node

Small Node.js web app. Listens on `PORT` (default 8080).
- `GET /` returns `ok`
- `GET /sub` returns a base64-encoded subscription
- `WS /ws` relay endpoint

Set `UUID`, `NODE_US`, `NODE_SG` environment variables on the host.
