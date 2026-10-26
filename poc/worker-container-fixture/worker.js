const fs = require("fs");
const http = require("http");
const net = require("net");
const crypto = require("crypto");

const socket = process.env.PROTRUS_WORKER_CONTROL_SOCKET;
const digest = process.env.PROTRUS_WORKER_ARTIFACT_DIGEST;
const revision = Number(process.env.PROTRUS_WORKER_REVISION);
const controlSecret = fs.readFileSync("/etc/protrus/control-secret", "utf8").trim();
const seenNonces = new Map();
try { fs.unlinkSync(socket); } catch (_) {}

function frame(value) {
  const bytes = Buffer.from(JSON.stringify(value));
  const length = Buffer.alloc(4);
  length.writeUInt32BE(bytes.length);
  return Buffer.concat([length, bytes]);
}
function state(kind) {
  return kind === "activate" ? "active" : kind === "stop" ? "absent" : kind === "drain" ? "draining" : "preparing";
}
const control = net.createServer((connection) => {
  let bytes = Buffer.alloc(0), accepted = false;
  connection.write(frame({
    protocol_version: 1, worker_build_digest: "sha256:fixture", runtime_id: "container-fixture",
    supported_component_abi_versions: [1], supported_capabilities: [], artifact_digest: digest,
    resolved_dependency_generations: [], nonce: [1, 2, 3]
  }));
  connection.on("data", (chunk) => {
    bytes = Buffer.concat([bytes, chunk]);
    while (bytes.length >= 4 && bytes.length >= 4 + bytes.readUInt32BE(0)) {
      const size = bytes.readUInt32BE(0), message = JSON.parse(bytes.subarray(4, 4 + size));
      bytes = bytes.subarray(4 + size);
      if (!accepted) {
        accepted = true;
        connection.write(frame({ session_id: message.session_id, runtime_id: "container-fixture",
          observed_binding: { artifact_digest: digest, dependency_generations: [] } }));
      } else {
        connection.write(frame({ operation_id: message.operation_id, observed_state: state(message.kind), retryable: false, outcome: "fixture" }));
      }
    }
  });
});
control.listen(socket);
http.createServer((request, response) => {
  if (request.url === "/__admin/health") return response.end("ok\n");
  // Fixture-only P5 probe. The numeric address avoids treating successful DNS
  // as proof of outbound TCP egress.
  if (request.url === "/__fixture/egress-probe") {
    let finished = false;
    const finish = (connected) => {
      if (finished) return;
      finished = true;
      response.setHeader("content-type", "application/json");
      response.end(JSON.stringify({ connected }));
    };
    const probe = net.connect({ host: "1.1.1.1", port: 80 });
    probe.setTimeout(1000, () => { probe.destroy(); finish(false); });
    probe.once("connect", () => { probe.destroy(); finish(true); });
    probe.once("error", () => finish(false));
    return;
  }
  if (request.url === "/__fixture/headers") {
    response.setHeader("content-type", "application/json");
    return response.end(JSON.stringify({
      demo: request.headers["x-demo"] || null,
      proxy: request.headers["proxy-test"] || null,
      sec: request.headers["sec-test"] || null,
    }));
  }
  if (request.url === "/__fixture/db-credential-probe") {
    try {
      const credentialPath = "/run/protrus/db-credentials.json";
      const credentials = JSON.parse(fs.readFileSync(credentialPath, "utf8"));
      let writable = true;
      try { const fd = fs.openSync(credentialPath, "r+"); fs.closeSync(fd); } catch (_) { writable = false; }
      response.setHeader("content-type", "application/json");
      return response.end(JSON.stringify({ readable: true, writable, scope: credentials.scope }));
    } catch (_) {
      response.statusCode = 500;
      return response.end();
    }
  }
  let body = "";
  request.on("data", (chunk) => body += chunk);
  request.on("end", () => {
    if (request.url !== "/__admin/mutation") return response.end(`${request.method}:${body}`);
    const ts = request.headers["x-protean-bridge-ts"], nonce = request.headers["x-protean-bridge-nonce"];
    const expected = crypto.createHmac("sha256", controlSecret).update(`${ts}\n${nonce}\n`).update(body).digest("base64");
    const now = Date.now(), timestamp = Number(ts);
    for (const [value, expiry] of seenNonces) if (expiry < now) seenNonces.delete(value);
    if (!ts || !nonce || !Number.isFinite(timestamp) || Math.abs(now - timestamp) > 30_000 || seenNonces.has(nonce) || request.headers["x-protean-bridge-sig"] !== expected) { response.statusCode = 401; return response.end(); }
    seenNonces.set(nonce, now + 30_000);
    const command = JSON.parse(body);
    const state = command.kind === "activate" ? "active" : command.kind === "stop" ? "absent" : command.kind === "drain" ? "draining" : "preparing";
    response.setHeader("content-type", "application/json");
    response.end(JSON.stringify({operation_id: command.operation_id, observed_state: state, retryable: false, outcome: "fixture"}));
  });
}).listen(8080, "0.0.0.0");
