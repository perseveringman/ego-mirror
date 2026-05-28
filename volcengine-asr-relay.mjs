import { createServer } from "node:http";
import { readFileSync, existsSync } from "node:fs";
import { extname, join, resolve } from "node:path";
import { randomUUID } from "node:crypto";
import { gzipSync, gunzipSync } from "node:zlib";
import WebSocket, { WebSocketServer } from "ws";

const ROOT = process.cwd();
loadEnv(join(ROOT, ".env.local"));

const PORT = Number(process.env.PORT || 8787);
const VOLC_ASR_ENDPOINT =
  process.env.VOLCENGINE_ASR_ENDPOINT || "wss://openspeech.bytedance.com/api/v3/sauc/bigmodel_async";
const VOLC_ASR_RESOURCE_ID = process.env.VOLCENGINE_ASR_RESOURCE_ID || "volc.bigasr.sauc.duration";
const VOLC_ASR_SAMPLE_RATE = Number(process.env.VOLCENGINE_ASR_SAMPLE_RATE || 16000);
const VOLC_AUTH_MODE = process.env.VOLCENGINE_AUTH_MODE || "legacy";

const PROTOCOL_VERSION = 0b0001;
const HEADER_SIZE = 0b0001;
const MSG_FULL_CLIENT = 0b0001;
const MSG_AUDIO_ONLY = 0b0010;
const MSG_FULL_SERVER = 0b1001;
const MSG_ERROR = 0b1111;
const FLAG_NONE = 0b0000;
const FLAG_SEQ = 0b0001;
const FLAG_LAST = 0b0010;
const SERIALIZE_NONE = 0b0000;
const SERIALIZE_JSON = 0b0001;
const COMPRESS_GZIP = 0b0001;

const MIME_TYPES = {
  ".html": "text/html; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".mjs": "text/javascript; charset=utf-8",
  ".json": "application/json; charset=utf-8",
  ".css": "text/css; charset=utf-8",
};

assertCredentials();

const server = createServer((req, res) => {
  const url = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
  if (url.pathname === "/health") {
    res.writeHead(200, { "content-type": "application/json; charset=utf-8" });
    res.end(JSON.stringify({ ok: true, relay: "volcengine-asr" }));
    return;
  }

  const pathname = decodeURIComponent(url.pathname === "/" ? "/index.html" : url.pathname);
  const filePath = resolve(ROOT, `.${pathname}`);
  if (!filePath.startsWith(ROOT) || !existsSync(filePath)) {
    res.writeHead(404);
    res.end("Not found");
    return;
  }

  res.writeHead(200, { "content-type": MIME_TYPES[extname(filePath)] || "application/octet-stream" });
  res.end(readFileSync(filePath));
});

const browserWss = new WebSocketServer({ noServer: true });

server.on("upgrade", (req, socket, head) => {
  const url = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
  if (url.pathname !== "/volcengine-asr") {
    socket.destroy();
    return;
  }
  browserWss.handleUpgrade(req, socket, head, (client) => browserWss.emit("connection", client, req));
});

browserWss.on("connection", (client) => attachAsrRelay(client));

server.listen(PORT, () => {
  console.log(`Ego Mirror server: http://localhost:${PORT}/`);
  console.log(`ASR Relay: ws://localhost:${PORT}/volcengine-asr`);
});

function attachAsrRelay(client) {
  let upstream = null;
  let upstreamReady = false;
  let closed = false;
  let sequence = 1;
  const pendingAudio = [];

  const sendClient = (payload) => {
    if (client.readyState === WebSocket.OPEN) client.send(JSON.stringify(payload));
  };

  const closeBoth = (reason = "closed") => {
    if (closed) return;
    closed = true;
    if (upstream && upstream.readyState === WebSocket.OPEN) {
      try {
        upstream.send(packAudioFrame(Buffer.alloc(0), true));
      } catch (error) {
        console.error("[asr/upstream-finish]", error.message);
      }
      upstream.close(1000, reason);
    }
    if (client.readyState === WebSocket.OPEN) client.close(1000, reason);
  };

  client.on("message", (raw, isBinary) => {
    try {
      if (!isBinary) {
        const frame = JSON.parse(Buffer.from(raw).toString("utf8"));
        if (frame.type === "config" || frame.type === "start") {
          if (!upstream) openUpstream(frame);
          return;
        }
        if (frame.type === "end") {
          if (upstreamReady) upstream.send(packAudioFrame(Buffer.alloc(0), true));
          return;
        }
        return;
      }

      const chunk = Buffer.isBuffer(raw) ? raw : Buffer.from(raw);
      if (!upstreamReady) {
        pendingAudio.push(chunk);
        if (pendingAudio.reduce((total, item) => total + item.length, 0) > 1024 * 1024) pendingAudio.shift();
        return;
      }
      upstream.send(packAudioFrame(chunk, false));
    } catch (error) {
      console.error("[asr/client-frame]", error);
      sendClient({ type: "error", error: error.message || "client_frame_error" });
    }
  });

  client.on("close", () => closeBoth("client_closed"));
  client.on("error", (error) => {
    console.error("[asr/client]", error.message);
    closeBoth("client_error");
  });

  function openUpstream(frame) {
    const requestId = randomUUID();
    upstream = new WebSocket(VOLC_ASR_ENDPOINT, { headers: buildVolcHeaders(requestId) });

    upstream.on("open", () => {
      upstreamReady = true;
      const request = buildFullClientRequest(frame);
      upstream.send(packMessage({
        msgType: MSG_FULL_CLIENT,
        flags: FLAG_SEQ,
        sequence: sequence++,
        serialization: SERIALIZE_JSON,
        compression: COMPRESS_GZIP,
        payload: Buffer.from(JSON.stringify(request), "utf8"),
      }));
      while (pendingAudio.length) upstream.send(packAudioFrame(pendingAudio.shift(), false));
      sendClient({ type: "ready" });
    });

    upstream.on("message", (data) => {
      try {
        const message = unpackMessage(Buffer.isBuffer(data) ? data : Buffer.from(data));
        if (message.msgType === MSG_ERROR) {
          sendClient({ type: "error", error: `${message.errorCode || "?"}: ${message.errorMessage || "upstream_error"}` });
          closeBoth("upstream_error");
          return;
        }
        if (message.msgType !== MSG_FULL_SERVER || !message.payload?.length) return;

        const payload = JSON.parse(message.payload.toString("utf8"));
        forwardRecognition(payload);
        if (message.isLast) {
          sendClient({ type: "end" });
          closeBoth("done");
        }
      } catch (error) {
        console.error("[asr/upstream-message]", error.message);
      }
    });

    upstream.on("close", () => {
      upstreamReady = false;
      sendClient({ type: "end" });
      closeBoth("upstream_closed");
    });
    upstream.on("error", (error) => {
      upstreamReady = false;
      console.error("[asr/upstream]", error.message);
      sendClient({ type: "error", error: "upstream_error" });
      closeBoth("upstream_error");
    });
  }

  function buildFullClientRequest(frame) {
    const request = frame.request || {};
    const hotwords = Array.isArray(request.hotwords) ? request.hotwords.filter(Boolean) : [];
    const payload = {
      user: { uid: "ego-mirror-local" },
      audio: {
        format: "pcm",
        codec: "raw",
        rate: Number(frame.audio?.sample_rate || VOLC_ASR_SAMPLE_RATE),
        bits: 16,
        channel: Number(frame.audio?.channel || 1),
      },
      request: {
        model_name: request.model_name || "bigmodel",
        enable_itn: request.enable_itn !== false,
        enable_punc: request.enable_punc !== false,
        enable_ddc: false,
        enable_nonstream: false,
        show_utterances: true,
        result_type: "full",
        enable_speaker_info: request.enable_speaker_info !== false,
        enable_channel_split: request.enable_channel_split === true,
      },
    };

    if (hotwords.length) {
      payload.request.corpus = {
        context: JSON.stringify({ hotwords: hotwords.map((word) => ({ word })) }),
      };
    }

    return payload;
  }

  function forwardRecognition(payload) {
    const result = payload?.result || {};
    const utterances = Array.isArray(result.utterances) ? result.utterances : [];
    const withText = utterances.filter((item) => typeof item.text === "string" && item.text.trim());

    if (withText.length) {
      for (const item of withText) {
        sendClient({
          type: item.definite ? "final" : "partial",
          text: item.text,
          speaker_id: item.speaker_id ?? item.speakerId ?? item.spk ?? null,
          start_time: item.start_time,
          end_time: item.end_time,
        });
      }
      return;
    }

    if (typeof result.text === "string" && result.text.trim()) {
      sendClient({
        type: utterances.some((item) => item.definite) ? "final" : "partial",
        text: result.text,
      });
    }
  }
}

function buildVolcHeaders(requestId) {
  const headers = {
    "X-Api-Resource-Id": VOLC_ASR_RESOURCE_ID,
    "X-Api-Connect-Id": requestId,
    "X-Api-Request-Id": requestId,
    "X-Api-Sequence": "-1",
  };

  if (VOLC_AUTH_MODE === "api-key") {
    headers["X-Api-Key"] = process.env.VOLCENGINE_API_KEY || process.env.VOLCENGINE_ACCESS_KEY;
  } else {
    headers["X-Api-App-Key"] = process.env.VOLCENGINE_APP_ID;
    headers["X-Api-Access-Key"] = process.env.VOLCENGINE_ACCESS_KEY;
  }

  return headers;
}

function packAudioFrame(payload, isLast) {
  return packMessage({
    msgType: MSG_AUDIO_ONLY,
    flags: isLast ? FLAG_LAST : FLAG_NONE,
    serialization: SERIALIZE_NONE,
    compression: COMPRESS_GZIP,
    payload,
  });
}

function packMessage({ msgType, flags, sequence, serialization, compression, payload }) {
  const compressed = compression === COMPRESS_GZIP ? gzipSync(payload) : payload;
  const hasSequence = (flags & FLAG_SEQ) !== 0;
  const header = Buffer.from([
    (PROTOCOL_VERSION << 4) | HEADER_SIZE,
    (msgType << 4) | flags,
    (serialization << 4) | compression,
    0,
  ]);
  const sequencePart = hasSequence ? Buffer.alloc(4) : Buffer.alloc(0);
  if (hasSequence) sequencePart.writeInt32BE(sequence || 1, 0);
  const sizePart = Buffer.alloc(4);
  sizePart.writeUInt32BE(compressed.length, 0);
  return Buffer.concat([header, sequencePart, sizePart, compressed]);
}

function unpackMessage(data) {
  if (data.length < 4) throw new Error("upstream frame too short");
  const headerBytes = (data[0] & 0x0f) * 4;
  const msgType = (data[1] >> 4) & 0x0f;
  const flags = data[1] & 0x0f;
  const serialization = (data[2] >> 4) & 0x0f;
  const compression = data[2] & 0x0f;
  let offset = headerBytes;

  if (msgType === MSG_ERROR) {
    const errorCode = data.length >= offset + 4 ? data.readUInt32BE(offset) : 0;
    offset += 4;
    const messageSize = data.length >= offset + 4 ? data.readUInt32BE(offset) : 0;
    offset += 4;
    const errorMessage =
      messageSize && data.length >= offset + messageSize ? data.subarray(offset, offset + messageSize).toString("utf8") : "";
    return { msgType, flags, errorCode, errorMessage };
  }

  if ((flags & FLAG_SEQ) !== 0) offset += 4;
  if (data.length < offset + 4) throw new Error("upstream frame missing payload size");
  const payloadSize = data.readUInt32BE(offset);
  offset += 4;
  if (data.length < offset + payloadSize) throw new Error("upstream frame incomplete payload");

  let payload = data.subarray(offset, offset + payloadSize);
  if (compression === COMPRESS_GZIP) payload = gunzipSync(payload);
  if (serialization !== SERIALIZE_JSON) payload = Buffer.from(payload);
  return { msgType, flags, payload, isLast: (flags & FLAG_LAST) !== 0 };
}

function loadEnv(filePath) {
  if (!existsSync(filePath)) return;
  const text = readFileSync(filePath, "utf8");
  for (const line of text.split(/\r?\n/)) {
    const trimmed = line.trim();
    if (!trimmed || trimmed.startsWith("#")) continue;
    const index = trimmed.indexOf("=");
    if (index < 0) continue;
    const key = trimmed.slice(0, index).trim();
    const raw = trimmed.slice(index + 1).trim();
    const value = raw.replace(/^['"]|['"]$/g, "");
    if (!process.env[key]) process.env[key] = value;
  }
}

function assertCredentials() {
  if (VOLC_AUTH_MODE === "api-key") {
    if (!process.env.VOLCENGINE_API_KEY && !process.env.VOLCENGINE_ACCESS_KEY) {
      throw new Error("Missing VOLCENGINE_API_KEY or VOLCENGINE_ACCESS_KEY in .env.local");
    }
    return;
  }

  if (!process.env.VOLCENGINE_APP_ID || !process.env.VOLCENGINE_ACCESS_KEY) {
    throw new Error("Missing VOLCENGINE_APP_ID or VOLCENGINE_ACCESS_KEY in .env.local");
  }
}
