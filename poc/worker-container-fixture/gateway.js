const http = require("http");

const origin = new URL(process.env.WORKER_ORIGIN);
const MAX_BODY_BYTES = 1024 * 1024;
const HOP_BY_HOP = new Set([
  "host", "content-length", "connection", "transfer-encoding", "upgrade",
  "keep-alive", "te", "trailer", "proxy-connection",
]);

function forwardRequestHeaders(headers) {
  return Object.fromEntries(Object.entries(headers).filter(([name]) => {
    const lower = name.toLowerCase();
    return !HOP_BY_HOP.has(lower) && !lower.startsWith("proxy-") && !lower.startsWith("sec-");
  }));
}

function forwardResponseHeaders(headers) {
  return Object.fromEntries(Object.entries(headers).filter(([name]) => !HOP_BY_HOP.has(name.toLowerCase())));
}

http.createServer({ maxHeaderSize: 8192 }, (request, response) => {
  const chunks = [];
  let bytes = 0;
  let rejected = false;
  request.on("data", (chunk) => {
    bytes += chunk.length;
    if (bytes > MAX_BODY_BYTES) {
      rejected = true;
      response.statusCode = 413;
      response.end();
      request.resume();
      return;
    }
    chunks.push(chunk);
  });
  request.on("end", () => {
    if (rejected) return;
    const body = Buffer.concat(chunks);
    const headers = forwardRequestHeaders(request.headers);
    headers["content-length"] = String(body.length);
    const upstream = http.request({
      hostname: origin.hostname,
      port: origin.port,
      path: request.url,
      method: request.method,
      headers,
    }, (upstreamResponse) => {
      const responseChunks = [];
      let responseBytes = 0;
      let responseRejected = false;
      upstreamResponse.on("data", (chunk) => {
        responseBytes += chunk.length;
        if (responseBytes > MAX_BODY_BYTES) {
          responseRejected = true;
          upstreamResponse.destroy();
          response.statusCode = 502;
          response.end();
          return;
        }
        responseChunks.push(chunk);
      });
      upstreamResponse.on("end", () => {
        if (responseRejected) return;
        const responseBody = Buffer.concat(responseChunks);
        const responseHeaders = forwardResponseHeaders(upstreamResponse.headers);
        responseHeaders["content-length"] = String(responseBody.length);
        response.writeHead(upstreamResponse.statusCode, responseHeaders);
        response.end(responseBody);
      });
    });
    upstream.on("error", () => { response.statusCode = 502; response.end(); });
    upstream.end(body);
  });
}).listen(8080, "0.0.0.0");
