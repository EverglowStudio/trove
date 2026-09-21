import { createServer } from "node:http";
import { createHash } from "node:crypto";

// Public synthetic loopback fixture only. No user files, browser control or secrets.
const image = Buffer.from('<svg xmlns="http://www.w3.org/2000/svg" width="640" height="360"><rect width="640" height="360" fill="#29443a"/><text x="40" y="190" fill="white" font-size="36">Trove loopback fixture</text></svg>');
const etag = `"${createHash("sha256").update(image).digest("hex")}"`;
const html = Buffer.from('<!doctype html><html lang="en"><meta charset="utf-8"><title>Trove loopback capture fixture</title><h1>Trove loopback capture fixture</h1><p>This image and the optional cookie are public synthetic data.</p><img src="/image.svg" alt="Trove synthetic image"><p><a href="/page-session">Open with a synthetic sign-in cookie</a></p></html>');

const server = createServer((request, response) => {
  if (!["GET", "HEAD"].includes(request.method)) { response.writeHead(405).end(); return; }
  const path = new URL(request.url, "http://127.0.0.1:19282").pathname;
  if (["/", "/page", "/page-session"].includes(path)) {
    const headers = { "content-type": "text/html; charset=utf-8", "content-length": html.length, "cache-control": "no-store" };
    if (path === "/page-session") headers["set-cookie"] = "trove_fixture=public-synthetic-value; Path=/; SameSite=Strict; HttpOnly";
    response.writeHead(200, headers).end(request.method === "HEAD" ? undefined : html);
    return;
  }
  if (path !== "/image.svg") { response.writeHead(404).end(); return; }
  const headers = { "content-type": "image/svg+xml", etag, "accept-ranges": "bytes", "cache-control": "no-store" };
  if (request.headers["if-match"] && request.headers["if-match"] !== etag) {
    response.writeHead(412, { ...headers, "content-length": 0 }).end(); return;
  }
  let first = 0;
  let last = image.length - 1;
  const range = request.headers.range;
  if (range) {
    const match = /^bytes=(\d+)-(\d+)$/.exec(range);
    if (!match || !Number.isSafeInteger(Number(match[1])) || !Number.isSafeInteger(Number(match[2]))
      || Number(match[1]) > Number(match[2]) || Number(match[2]) >= image.length) {
      response.writeHead(416, { ...headers, "content-range": `bytes */${image.length}`, "content-length": 0 }).end(); return;
    }
    first = Number(match[1]); last = Number(match[2]);
    headers["content-range"] = `bytes ${first}-${last}/${image.length}`;
  }
  headers["content-length"] = last - first + 1;
  response.writeHead(range ? 206 : 200, headers).end(request.method === "HEAD" ? undefined : image.subarray(first, last + 1));
});
server.requestTimeout = 5000;
server.headersTimeout = 5000;
server.maxConnections = 8;
server.listen(19282, "127.0.0.1", () => process.stdout.write('Open http://127.0.0.1:19282/page for the public capture fixture.\n'));
function stop() { server.close(); server.closeAllConnections(); }
process.once("SIGTERM", stop);
process.once("SIGINT", stop);
