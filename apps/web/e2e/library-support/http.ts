import { createHash } from "node:crypto";
import { createServer, request as httpRequest } from "node:http";
import { request as httpsRequest } from "node:https";
import type { IncomingMessage, ServerResponse } from "node:http";

export type Fault = "expiry" | "denied" | "precondition" | "whole" | "etag" | "range" | "overflow" | "disconnect" | "hold-body";
export interface RangeRow {
  hash: string; range: string; ifMatch: string; ticket: string;
  status: number; bytes: number; disconnected: boolean;
}

/** Test-only HTTP fault boundary. All metadata, authentication and bytes come
 * from the real upstream server; it has no Item, Client, or Ready implementation. */
export async function libraryHttp(upstream: string) {
  const origin = new URL(upstream);
  const rows: RangeRow[] = [];
  let armed: { fault: Fault; range: string } | null = null;
  let releaseBody: (() => void) | null = null;
  let held = false;
  let active = 0;
  let openReads = 0;
  const drains = new Set<Promise<void>>();
  const cors = {
    "access-control-allow-origin": "http://127.0.0.1:4186",
    "access-control-allow-methods": "GET, POST, OPTIONS",
    "access-control-allow-headers": "authorization, content-type, connect-protocol-version, connect-timeout-ms, range, if-match",
    "access-control-expose-headers": "etag, content-range, content-length, content-encoding",
    "cross-origin-resource-policy": "cross-origin",
  };
  function forward(request: IncomingMessage, response: ServerResponse): Promise<void> {
    return new Promise(resolve => {
      if (request.method === "OPTIONS") { response.writeHead(204, cors); response.end(); resolve(); return; }
      const path = request.url ?? "/";
      if (!path.startsWith("/") || path.startsWith("//")) { response.writeHead(400); response.end(); resolve(); return; }
      const url = new URL(path, origin);
      const match = /^\/weft\/files\/([a-f0-9]{64})$/.exec(url.pathname);
      if (url.pathname.endsWith("FileService/OpenRead")) openReads++;
      const row: RangeRow | null = match ? {
        hash: match[1]!, range: String(request.headers.range ?? ""), ifMatch: String(request.headers["if-match"] ?? ""),
        ticket: createHash("sha256").update(url.searchParams.get("cap") ?? "").digest("hex"),
        status: 0, bytes: 0, disconnected: false,
      } : null;
      if (row) { rows.push(row); active++; }
      const fault = row && armed?.range === row.range ? armed.fault : null;
      if (fault) armed = null;
      let outgoing: ReturnType<typeof httpRequest> | null = null;
      let releaseThisBody: (() => void) | null = null;
      let bodyPump: Promise<void> = Promise.resolve();
      let finished = false;
      const complete = () => {
        if (finished) return;
        finished = true;
        if (row) { row.disconnected = !response.writableFinished; active--; }
        releaseThisBody?.();
        outgoing?.destroy();
        void bodyPump.then(resolve, resolve);
      };
      response.once("close", complete);
      response.once("finish", complete);
      if (["expiry", "denied", "precondition", "whole"].includes(fault ?? "")) {
        const status = fault === "precondition" ? 412 : fault === "whole" ? 200 : 403;
        row!.status = status;
        if (fault === "denied") armed = { fault, range: row!.range };
        response.writeHead(status, { ...cors, "content-length": 0 });
        response.end();
        return;
      }
      // Forward the real Connect wire and its authentication unchanged. Only
      // the test-owned HTTP origin changes, never the server's Item metadata.
      outgoing = (url.protocol === "https:" ? httpsRequest : httpRequest)(url, {
        method: request.method, headers: { ...request.headers, host: url.host },
      }, incoming => {
        const status = incoming.statusCode ?? 502;
        const headers = { ...incoming.headers, ...cors };
        delete headers["transfer-encoding"];
        delete headers.connection;
        if (fault === "etag") headers.etag = '"m12-wrong-etag"';
        if (fault === "range") headers["content-range"] = "bytes 0-0/1";
        if (fault === "overflow" && headers["content-length"]) headers["content-length"] = String(Number(headers["content-length"]) + 1);
        if (row) row.status = status;
        response.writeHead(status, headers);
        if (fault !== "hold-body" && fault !== "disconnect" && fault !== "overflow") {
          incoming.on("data", (bytes: Buffer) => { if (row) row.bytes += bytes.length; });
          incoming.once("error", () => response.destroy());
          incoming.pipe(response);
          return;
        }
        bodyPump = (async () => {
          let first = true;
          for await (const value of incoming) {
            const bytes = Buffer.isBuffer(value) ? value : Buffer.from(value);
            if ((fault === "hold-body" || fault === "disconnect") && first && bytes.length) {
              first = false;
              const gate = new Promise<void>(done => { releaseThisBody = done; releaseBody = done; });
              response.flushHeaders();
              response.write(bytes.subarray(0, 1));
              if (row) row.bytes++;
              held = true;
              await gate;
              held = false;
              if (releaseBody === releaseThisBody) releaseBody = null;
              releaseThisBody = null;
              if (response.destroyed) return;
              // Terminate the real partial body after the test observes its headers.
              if (fault === "disconnect") { response.destroy(); return; }
              response.write(bytes.subarray(1));
              if (row) row.bytes += bytes.length - 1;
            } else {
              if (response.destroyed) return;
              response.write(bytes);
              if (row) row.bytes += bytes.length;
            }
          }
          if (fault === "overflow") { response.write(Buffer.alloc(1)); if (row) row.bytes++; }
          response.end();
        })().catch(() => { response.destroy(); });
      });
      outgoing.once("error", () => { if (!response.headersSent) response.writeHead(502, cors); response.end(); });
      request.once("aborted", () => outgoing?.destroy());
      request.pipe(outgoing);
    });
  }
  const server = createServer((request, response) => {
    const drain = forward(request, response);
    drains.add(drain);
    void drain.finally(() => drains.delete(drain));
  });
  await new Promise<void>((resolve, reject) => { server.once("error", reject); server.listen(0, "127.0.0.1", resolve); });
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Library media HTTP fault server has no TCP address.");
  return {
    url: `http://127.0.0.1:${address.port}`, rows,
    arm(fault: Fault, range: string) { armed = { fault, range }; },
    inspect: () => ({ held, active, openReads }),
    release() { releaseBody?.(); },
    async close() {
      releaseBody?.();
      server.closeAllConnections();
      await Promise.allSettled([...drains]);
      await new Promise<void>((resolve, reject) => server.close(error => error ? reject(error) : resolve()));
    },
  };
}
