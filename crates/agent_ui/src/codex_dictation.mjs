import { spawn, spawnSync } from "node:child_process";
import { mkdtemp, mkdir, rm, symlink } from "node:fs/promises";
import { createServer } from "node:http";
import { createHash, randomBytes } from "node:crypto";
import { existsSync } from "node:fs";
import { createInterface } from "node:readline";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { tmpdir, homedir } from "node:os";

const streaming = process.argv.includes("--stream-pcm");
let wavBytes;
if (!streaming) {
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
  wavBytes = Buffer.concat(chunks);
  if (
    wavBytes.length > 20 * 1024 * 1024 ||
    wavBytes.length < 44 ||
    wavBytes.toString("ascii", 0, 4) !== "RIFF" ||
    wavBytes.toString("ascii", 8, 12) !== "WAVE"
  ) {
    console.error("Expected a WAV file smaller than 20 MiB.");
    process.exit(2);
  }
  if (
    wavBytes.toString("ascii", 12, 16) !== "fmt " ||
    wavBytes.readUInt32LE(16) !== 16 ||
    wavBytes.readUInt16LE(20) !== 1 ||
    wavBytes.readUInt16LE(22) !== 1 ||
    wavBytes.readUInt32LE(24) !== 16000 ||
    wavBytes.readUInt16LE(34) !== 16 ||
    wavBytes.toString("ascii", 36, 40) !== "data" ||
    wavBytes.readUInt32LE(40) !== wavBytes.length - 44 ||
    wavBytes.length <= 44 ||
    (wavBytes.length - 44) % 2 !== 0 ||
    wavBytes.length - 44 > 180 * 16000 * 2
  ) {
    console.error("Expected a 16 kHz mono PCM WAV recording up to three minutes.");
    process.exit(2);
  }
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
const modulePath = process.env.ZED_DICTATION_WEBRTC_MODULE || join(
  process.env.XDG_DATA_HOME || join(homedir(), ".local", "share"),
  "zed", "codex-dictation", "node_modules", "@roamhq", "wrtc", "lib", "index.js",
);
let RTCPeerConnection, nonstandard;
try {
  ({ RTCPeerConnection, nonstandard } = (await import(pathToFileURL(modulePath))).default);
} catch {
  console.error("Native WebRTC is unavailable. Run script/install-codex-dictation-webrtc on the machine running Zed.");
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
// client receives the transcript directly on the WebRTC data channel.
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
const peer = new RTCPeerConnection({ iceServers: [] });
const source = new nonstandard.RTCAudioSource();
const track = source.createTrack();
peer.addTrack(track);
const channel = peer.createDataChannel("oai-events");
const voiceEvents = [];
channel.onmessage = (event) => {
  try { voiceEvents.push(JSON.parse(event.data)); } catch {}
};
childEnvironment.CODEX_HOME = codexHome;
const child = spawn(codexPath, ["app-server"], { cwd: dir, env: childEnvironment, stdio: ["pipe", "pipe", "ignore"] });
let processError;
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
      processError = "Unexpected agent turn; dictation was stopped.";
      track.stop();
      peer.close();
      failSession(Error(processError));
    }
  }
});
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
let cleaned = false;
async function cleanup() {
  if (cleaned) return;
  cleaned = true;
  child.kill();
  track.stop();
  peer.close();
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
  await peer.setLocalDescription(await peer.createOffer());
  for (let i = 0; i < 50 && peer.iceGatheringState !== "complete"; i++) await sleep(100);
  const offer = peer.localDescription.sdp;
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
  await peer.setRemoteDescription({ type: "answer", sdp: answer.sdp });
  let ready = false;
  for (let i = 0; i < 200; i++) {
    if (channel.readyState === "open" && voiceEvents.some((event) => event.type === "session.started")) {
      ready = true;
      break;
    }
    await sleep(100);
  }
  if (!ready) throw Error("WebRTC data channel or session did not become ready");
  async function sendAudio(data) {
    if (processError) throw Error(processError);
    if (gatewaySockets.size === 0) throw Error("Dictation gateway disconnected");
    if (events.some((event) => ["thread/realtime/error", "thread/realtime/closed"].includes(event.method))) {
      throw Error("Codex voice session ended during recording.");
    }
    const samples = new Int16Array(160);
    for (let i = 0; i < 160 && i * 2 + 1 < data.length; i++) samples[i] = data.readInt16LE(i * 2);
    source.onData({ samples, sampleRate: 16000, bitsPerSample: 16, channelCount: 1, numberOfFrames: 160 });
    await sleep(10);
  }
  if (streaming) {
    let pendingAudio = Buffer.alloc(0);
    let inputSize = 0;
    for await (const chunk of process.stdin) {
      inputSize += chunk.length;
      if (inputSize > 180 * 16000 * 2) throw Error("Audio exceeds the recording limit.");
      pendingAudio = Buffer.concat([pendingAudio, chunk]);
      while (pendingAudio.length >= 320) {
        await sendAudio(pendingAudio.subarray(0, 320));
        pendingAudio = pendingAudio.subarray(320);
      }
    }
    if (!inputSize || inputSize % 2) throw Error("Invalid PCM recording.");
    if (pendingAudio.length) await sendAudio(pendingAudio);
  } else {
    const data = wavBytes.subarray(44);
    for (let offset = 0; offset < data.length; offset += 320) {
      await sendAudio(data.subarray(offset, offset + 320));
    }
  }
  await sleep(4000);
  channel.send(JSON.stringify({ type: "session.close" }));
  let closed = false;
  for (let i = 0; i < 150; i++) {
    if (voiceEvents.some((event) => event.type === "session.closed")) {
      closed = true;
      break;
    }
    await sleep(100);
  }
  const seen = new Set();
  const texts = voiceEvents.filter((event) => {
    if (event.type !== "input_transcript.added" || !event.item?.text) return false;
    if (event.item.id == null) return true;
    if (seen.has(event.item.id)) return false;
    seen.add(event.item.id);
    return true;
  }).map((event) => event.item.text);
  if (!closed) throw Error("Voice session did not confirm closure");
  if (gatewaySockets.size === 0) throw Error("Dictation gateway disconnected");
  if (events.some((e) => e.method === "turn/started")) throw Error("Unexpected agent turn");
  if (!texts.length) throw Error("No transcription event received");
  await rpc("thread/realtime/stop", { threadId: thread });
  peer.close();
  console.log(texts.join(""));
} catch (error) {
  console.error(`Codex dictation failed: ${error.message}`);
  process.exitCode = 1;
} finally {
  await cleanup();
  process.exit(process.exitCode || 0);
}
