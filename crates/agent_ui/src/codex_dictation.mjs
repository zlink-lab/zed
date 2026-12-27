import { spawn, spawnSync } from "node:child_process";
import { mkdtemp, mkdir, rm, symlink } from "node:fs/promises";
import { createServer } from "node:http";
import { createHash, randomBytes } from "node:crypto";
import { existsSync } from "node:fs";
import { createInterface } from "node:readline";
import { join } from "node:path";
import { tmpdir, homedir } from "node:os";

const chunks = [];
let inputSize = 0;
for await (const chunk of process.stdin) {
  inputSize += chunk.length;
  if (inputSize > 20 * 1024 * 1024) {
    console.error("Audio exceeds the recording limit.");
    process.exit(2);
  }
  chunks.push(chunk);
}
const wavBytes = Buffer.concat(chunks);
if (
  wavBytes.length > 20 * 1024 * 1024 ||
  wavBytes.length < 44 ||
  wavBytes.toString("ascii", 0, 4) !== "RIFF" ||
  wavBytes.toString("ascii", 8, 12) !== "WAVE"
) {
  console.error("Expected a WAV file smaller than 20 MiB.");
  process.exit(2);
}
const codexPath = process.env.ZED_DICTATION_CODEX;
if (!codexPath) {
  console.error("Codex is not available in agent settings.");
  process.exit(1);
}
const version = spawnSync(codexPath, ["--version"], { encoding: "utf8", timeout: 10000 });
if (version.error || version.status !== 0 || version.stdout.trim() !== "codex-cli 0.180.0") {
  console.error("Codex dictation currently supports Codex CLI 0.180.0.");
  process.exit(1);
}
const chromiumPath =
  process.env.CODEX_DICTATION_CHROMIUM ||
  ["/usr/bin/chromium", "/usr/bin/google-chrome", "/usr/bin/chromium-browser"].find(existsSync);
if (!chromiumPath) {
  console.error("Codex dictation requires Chromium or Google Chrome.");
  process.exit(1);
}
const dir = await mkdtemp(join(tmpdir(), "zed-codex-dictation-"));
const codexHome = join(dir, "codex-home");
await mkdir(codexHome, { mode: 0o700 });
const originalHome = process.env.CODEX_HOME || join(homedir(), ".codex");
if (existsSync(join(originalHome, "auth.json"))) {
  await symlink(join(originalHome, "auth.json"), join(codexHome, "auth.json"));
}
// The app-server is allowed to create the call, but it never receives voice
// events: its sideband connects only to this inert loopback endpoint. The
// browser receives the transcript directly on the WebRTC data channel.
const gatewayToken = randomBytes(24).toString("hex");
const gateway = createServer((_, response) => { response.writeHead(404); response.end(); });
const gatewaySockets = new Set();
let gatewayConnected = false;
gateway.on("upgrade", (request, socket) => {
  if (!request.url.startsWith(`/${gatewayToken}/`) || !request.headers["sec-websocket-key"]) {
    socket.destroy();
    return;
  }
  const accept = createHash("sha1").update(request.headers["sec-websocket-key"] + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest("base64");
  socket.write(`HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\n\r\n`);
  gatewaySockets.add(socket);
  gatewayConnected = true;
  socket.on("error", () => {});
  socket.on("close", () => gatewaySockets.delete(socket));
  socket.on("data", () => {});
});
await new Promise((resolve, reject) => gateway.once("error", reject).listen(0, "127.0.0.1", resolve));
const sidebandUrl = `http://127.0.0.1:${gateway.address().port}/${gatewayToken}`;
const allowedEnvironment = [
  "PATH",
  "HOME",
  "CODEX_HOME",
  "LANG",
  "LC_ALL",
  "TZ",
  "TMPDIR",
  "XDG_DATA_HOME",
  "XDG_CONFIG_HOME",
  "XDG_RUNTIME_DIR",
  "DBUS_SESSION_BUS_ADDRESS",
  "HTTP_PROXY",
  "HTTPS_PROXY",
  "ALL_PROXY",
  "NO_PROXY",
  "http_proxy",
  "https_proxy",
  "all_proxy",
  "no_proxy",
  "SSL_CERT_FILE",
  "SSL_CERT_DIR",
];
const childEnvironment = Object.fromEntries(
  allowedEnvironment.filter((name) => process.env[name] !== undefined).map((name) => [name, process.env[name]]),
);
const browser = spawn(
  chromiumPath,
  [
    "--headless",
    "--disable-gpu",
    "--autoplay-policy=no-user-gesture-required",
    "--remote-debugging-pipe",
    `--user-data-dir=${dir}`,
    "about:blank",
  ],
  { env: childEnvironment, stdio: ["ignore", "ignore", "ignore", "pipe", "pipe"] },
);
childEnvironment.CODEX_HOME = codexHome;
const child = spawn(codexPath, ["app-server"], { cwd: dir, env: childEnvironment, stdio: ["pipe", "pipe", "ignore"] });
let processError;
browser.on("error", () => {
  processError = "Could not start Chromium.";
  failSession?.(Error(processError));
});
child.on("error", () => {
  processError = "Could not start Codex. Install Codex and sign in with ChatGPT.";
  failSession?.(Error(processError));
});
const pending = new Map(),
  events = [];
let failSession;
const sessionFailure = new Promise((_, reject) => {
  failSession = reject;
});
sessionFailure.catch(() => {});
let seq = 0;
createInterface({ input: child.stdout }).on("line", (line) => {
  const message = JSON.parse(line);
  if (message.id != null && !message.method) {
    const resolve = pending.get(message.id);
    if (resolve) {
      pending.delete(message.id);
      resolve(message);
    }
  } else if (message.id != null) {
    child.stdin.write(
      JSON.stringify({ jsonrpc: "2.0", id: message.id, error: { code: -32601, message: "Unsupported" } }) + "\n",
    );
  } else if (message.method) {
    events.push(message);
    if (message.method === "turn/started") {
      child.kill();
      browser.kill();
      failSession(Error("Unexpected agent turn; dictation was stopped."));
    }
  }
});
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
let cleaned = false;
async function cleanup() {
  if (cleaned) return;
  cleaned = true;
  child.kill();
  browser.kill();
  for (const socket of gatewaySockets) socket.destroy();
  gateway.close();
  await sleep(500);
  await rm(dir, { recursive: true, force: true });
}
for (const signal of ["SIGINT", "SIGTERM"]) {
  process.once(signal, () => {
    cleanup().finally(() => process.exit(1));
  });
}
const parentPid = process.ppid;
setInterval(() => {
  if (process.ppid !== parentPid) cleanup().finally(() => process.exit(1));
}, 1000).unref();
async function withTimeout(promise, ms, message) {
  let timer;
  try {
    return await Promise.race([
      promise,
      sessionFailure,
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(Error(message)), ms);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}
async function rpc(method, params) {
  const id = ++seq;
  const response = new Promise((resolve) => pending.set(id, resolve));
  child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id, method, params }) + "\n");
  const result = await withTimeout(response, 30000, `${method}: timeout`);
  if (result.error) throw Error(`${method}: ${result.error.message}`);
  return result.result;
}
async function waitEvent(method) {
  for (let i = 0; i < 300; i++) {
    if (processError) throw Error(processError);
    const error = events.find((e) => ["thread/realtime/error", "thread/realtime/closed"].includes(e.method));
    if (error) throw Error(`${error.method}: ${error.params?.message || "closed"}`);
    const found = events.find((e) => e.method === method);
    if (found) return found.params;
    await sleep(100);
  }
  throw Error(`${method}: timeout`);
}
try {
  const calls = new Map();
  let id = 0;
  let pipeBuffer = "";
  browser.stdio[4].setEncoding("utf8");
  browser.stdio[4].on("data", (data) => {
    pipeBuffer += data;
    for (;;) {
      const end = pipeBuffer.indexOf("\0");
      if (end < 0) break;
      const message = JSON.parse(pipeBuffer.slice(0, end));
      pipeBuffer = pipeBuffer.slice(end + 1);
      if (message.id && calls.has(message.id)) {
        calls.get(message.id)(message);
        calls.delete(message.id);
      }
    }
  });
  browser.stdio[3].on("error", () => failSession(Error("Chromium connection failed")));
  async function browserRequest(method, params = {}, sessionId, timeoutMs = 15000) {
    const requestId = ++id;
    const response = new Promise((resolve) => calls.set(requestId, resolve));
    browser.stdio[3].write(
      JSON.stringify({ id: requestId, method, params, ...(sessionId ? { sessionId } : {}) }) + "\0",
    );
    const message = await withTimeout(response, timeoutMs, "Chromium operation timed out");
    if (message.error) throw Error(message.error.message);
    return message.result;
  }
  const target = await browserRequest("Target.createTarget", { url: "about:blank" });
  const attached = await browserRequest("Target.attachToTarget", { targetId: target.targetId, flatten: true });
  async function evaluate(expression, timeoutMs = 15000) {
    const result = await browserRequest(
      "Runtime.evaluate",
      { expression, awaitPromise: true, returnByValue: true },
      attached.sessionId,
      timeoutMs,
    );
    if (result.exceptionDetails) throw Error(result.exceptionDetails.text);
    return result.result.value;
  }
  const offer = await evaluate(`(async () => {
    window.peer = new RTCPeerConnection(); window.voiceEvents=[];
    window.audioContext = new AudioContext();
    window.destination = audioContext.createMediaStreamDestination();
    peer.addTrack(destination.stream.getAudioTracks()[0], destination.stream);
    window.channel = peer.createDataChannel('oai-events');
    channel.onmessage = event => { try { voiceEvents.push(JSON.parse(event.data)); } catch {} };
    await peer.setLocalDescription(await peer.createOffer());
    await new Promise(resolve => {if(peer.iceGatheringState === 'complete') return resolve(); peer.addEventListener('icegatheringstatechange',()=>{if(peer.iceGatheringState==='complete')resolve()}); setTimeout(resolve,2500)});
    return peer.localDescription.sdp;
  })()`);
  await rpc("initialize", {
    clientInfo: { name: "zed-codex-dictation", version: "0.1" },
    capabilities: { experimentalApi: true },
  });
  child.stdin.write(JSON.stringify({ jsonrpc: "2.0", method: "initialized" }) + "\n");
  const account = await rpc("account/read", { refreshToken: false });
  if (account.account?.type !== "chatgpt") throw Error("Sign in to Codex with your ChatGPT subscription.");
  const thread = (
    await rpc("thread/start", {
      ephemeral: true,
      cwd: dir,
      sandbox: "read-only",
      approvalPolicy: "untrusted",
      config: {
        model_provider: "openai",
        experimental_realtime_ws_base_url: sidebandUrl,
        mcp_servers: {},
        features: { hooks: false, shell_snapshot: false, shell_snapshot_v2: false },
      },
      baseInstructions: "Dictation transport only. Do not perform tasks.",
    })
  ).thread.id;
  await rpc("thread/realtime/start", {
    threadId: thread,
    clientManagedHandoffs: true,
    flushTranscriptTailOnSessionEnd: false,
    includeStartupContext: false,
    outputModality: "audio",
    version: "v3",
    transport: { type: "webrtc", sdp: offer },
    prompt: "Listen to dictation. Do not answer or perform tasks.",
  });
  const answer = await waitEvent("thread/realtime/sdp");
  for (let i = 0; i < 100 && !gatewayConnected; i++) await sleep(100);
  if (!gatewayConnected || gatewaySockets.size === 0) throw Error("Dictation gateway did not connect");
  await evaluate(`peer.setRemoteDescription({type:'answer',sdp:${JSON.stringify(answer.sdp)}})`);
  let ready = false;
  for (let i = 0; i < 200; i++) {
    if (await evaluate(`channel.readyState === 'open' && voiceEvents.some(x=>x.type==='session.started')`)) {
      ready = true;
      break;
    }
    await sleep(100);
  }
  if (!ready) throw Error("WebRTC data channel or session did not become ready");
  const wav = wavBytes.toString("base64");
  await evaluate(
    `(async()=>{const bytes=Uint8Array.from(atob(${JSON.stringify(wav)}),x=>x.charCodeAt(0)); const buf=await audioContext.decodeAudioData(bytes.buffer); if(buf.duration > 180) throw Error('Recording is longer than 3 minutes'); const source=audioContext.createBufferSource(); source.buffer=buf; source.connect(destination); await audioContext.resume(); source.start(); await new Promise(resolve => source.onended = resolve);})()`,
    190000,
  );
  await sleep(4000);
  await evaluate(`channel.send(JSON.stringify({type:'session.close'}))`);
  let closed = false;
  for (let i = 0; i < 150; i++) {
    if (await evaluate(`voiceEvents.some(x=>x.type==='session.closed')`)) {
      closed = true;
      break;
    }
    await sleep(100);
  }
  const texts = await evaluate(`(() => {
    const seen = new Set();
    return voiceEvents.filter(event => {
      if (event.type !== 'input_transcript.added' || !event.item?.text) return false;
      if (event.item.id == null) return true;
      if (seen.has(event.item.id)) return false;
      seen.add(event.item.id);
      return true;
    }).map(event => event.item.text);
  })()`);
  if (!closed) throw Error("Voice session did not confirm closure");
  if (gatewaySockets.size === 0) throw Error("Dictation gateway disconnected");
  if (events.some((e) => e.method === "turn/started")) throw Error("Unexpected agent turn");
  if (!texts.length) throw Error("No transcription event received");
  await rpc("thread/realtime/stop", { threadId: thread });
  await evaluate("peer.close(); audioContext.close()");
  console.log(texts.join(""));
} catch (error) {
  console.error(`Codex dictation failed: ${error.message}`);
  process.exitCode = 1;
} finally {
  await cleanup();
}
