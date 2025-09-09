// server.js
// ENV (для локалки через PowerShell перед запуском):
// $env:PORT="3100"
// $env:CRM_BASE="http://127.0.0.1:8000/api"
// $env:ME_ENDPOINT="/whatsapp/me/"
// $env:WHATSAPP_NODE_TOKEN="change-me"
// $env:JWT_SECRET="devjwtsecret"         // == SIMPLE_JWT['SIGNING_KEY'] в DRF
// $env:CORS_ORIGINS="http://localhost:3100,http://127.0.0.1:8000"
// $env:JWT_ISS=""                        // (необяз.) issuer для дополнительной проверки
// $env:JWT_AUD=""                        // (необяз.) audience для дополнительной проверки
// $env:IDLE_CLEANUP_MINUTES="10"         // (необяз.) время простоя перед выгрузкой клиента
// $env:AUTH_CACHE_TTL_MS="60000"         // (необяз.) TTL кэша результата /me (по умолчанию 60с)
// --- РЕКОМЕНДУЕМО ДЛЯ СТАБИЛЬНОСТИ PUPPETEER ---
// $env:CHROME_PATH="C:\Program Files\Google\Chrome\Application\chrome.exe"   // путь к Chrome (укажи свой)
// $env:WA_HEADLESS="1"   // "0" чтобы видеть окно для отладки
// node server.js

const express = require("express");
const http = require("http");
const cors = require("cors");
const { Server } = require("socket.io");
const axios = require("axios");
const QRCode = require("qrcode");
const jwt = require("jsonwebtoken");
const rateLimit = require("express-rate-limit");
const { Client, LocalAuth, MessageMedia } = require("whatsapp-web.js");

// ---- конфиг из ENV ----
const PORT = process.env.PORT || 3100;
const CRM_BASE = (process.env.CRM_BASE || "http://127.0.0.1:8000/api").replace(/\/$/, "");
const ME_ENDPOINT = process.env.ME_ENDPOINT || "/whatsapp/me/";
const WHATSAPP_NODE_TOKEN = process.env.WHATSAPP_NODE_TOKEN || "change-me";
const JWT_SECRET = process.env.JWT_SECRET || "devjwtsecret";
const JWT_ISS = process.env.JWT_ISS || undefined;
const JWT_AUD = process.env.JWT_AUD || undefined;
const IDLE_CLEANUP_MINUTES = Number(process.env.IDLE_CLEANUP_MINUTES || 10);
const AUTH_CACHE_TTL_MS = Number(process.env.AUTH_CACHE_TTL_MS || 60_000);
const CHROME_PATH = process.env.CHROME_PATH || null;
const WA_HEADLESS = (process.env.WA_HEADLESS ?? "1") !== "0";

const CORS_ORIGINS = (process.env.CORS_ORIGINS || "http://localhost:3100,http://127.0.0.1:8000")
  .split(",").map(s => s.trim()).filter(Boolean);

// ---- axios с таймаутом ----
const axiosHTTP = axios.create({
  timeout: 10_000,
  validateStatus: s => s >= 200 && s < 500
});

// ---- базовая инициализация ----
const app = express();
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: CORS_ORIGINS, credentials: true } });

app.use(express.json({ limit: "25mb" })); // достаточно для изображений/аудио в base64
app.use(cors({ origin: CORS_ORIGINS }));
app.use(express.static("public")); // index.html в ./public

// ---- состояние ----
const clients     = new Map(); // companyId -> WA Client
const statuses    = new Map(); // companyId -> { status: 'connected'|'pending_qr'|'disconnected'|..., qr? }
const clientBoot  = new Map(); // companyId -> Promise<Client> (дедупликация запуска)
const idleTimers  = new Map(); // companyId -> Timeout
const room = cid => `company:${cid}`;

// Кэш /whatsapp/me/ (token -> {me, fetchedAt, expMs})
const meCache = new Map(); 
const meBoot  = new Map(); // dedupe одновременных запросов

// ---- утилиты ----

// 1) Узнаём у DRF, к какой компании принадлежит токен
async function fetchMe(token) {
  const url = `${CRM_BASE}${ME_ENDPOINT.startsWith("/") ? ME_ENDPOINT : `/${ME_ENDPOINT}`}`;
  const r = await axiosHTTP.get(url, { headers: { Authorization: `Bearer ${token}` } });
  if (r.status !== 200) throw new Error(`DRF /me error: ${r.status}`);
  const data = r.data || {};
  const company_id = String(data.company_id || data.company || data.companyId || "");
  const can = typeof data.can_view_whatsapp === "boolean" ? data.can_view_whatsapp : true;
  return { ...data, company_id, can_view_whatsapp: can };
}

// Кэшированный /me с TTL и учётом exp JWT
async function getMeCached(token, decodedJWT) {
  const now = Date.now();
  const cached = meCache.get(token);
  if (cached && (now - cached.fetchedAt) < AUTH_CACHE_TTL_MS && (!cached.expMs || cached.expMs > now + 5000)) {
    return cached.me;
  }
  if (meBoot.has(token)) return meBoot.get(token);

  const boot = (async () => {
    const me = await fetchMe(token);
    const expMs = decodedJWT?.exp ? decodedJWT.exp * 1000 : undefined;
    meCache.set(token, { me, fetchedAt: Date.now(), expMs });
    meBoot.delete(token);
    return me;
  })();

  meBoot.set(token, boot);
  return boot;
}

// 2) Пишем статус сессии в DRF (для хранения)
async function upsertToDRF(companyId, payload) {
  try {
    const url = `${CRM_BASE}/whatsapp/companies/${companyId}/wa/session/upsert/`;
    const r = await axiosHTTP.post(url, payload, { headers: { "X-WA-TOKEN": WHATSAPP_NODE_TOKEN } });
    if (r.status >= 400) throw new Error(`DRF upsert ${r.status}`);
  } catch (e) {
    console.error("DRF upsert error:", e?.response?.status, e?.response?.data || e.message);
  }
}

// 3) Старт/получение WA-клиента для компании (с дедупликацией)
async function ensureClient(companyId) {
  if (clients.has(companyId)) return clients.get(companyId);
  if (clientBoot.has(companyId)) return clientBoot.get(companyId);

  const boot = (async () => {
    const client = new Client({
      authStrategy: new LocalAuth({ clientId: String(companyId) }),
      puppeteer: {
        headless: WA_HEADLESS,
        executablePath: CHROME_PATH || undefined, // явно используем установленный Chrome
        args: [
          "--no-sandbox",
          "--disable-setuid-sandbox",
          "--disable-dev-shm-usage",
          "--disable-accelerated-2d-canvas",
          "--no-first-run",
          "--no-zygote",
          "--single-process",
          "--disable-gpu",
        ]
      },
      // фиксируем версию веб-клиента локально (меньше падений, когда WA Web обновляется)
      webVersionCache: { type: "local" }
    });

    client.on("qr", async qr => {
      const qrDataUrl = await QRCode.toDataURL(qr);
      const payload = { status: "pending_qr", qr: qrDataUrl };
      statuses.set(companyId, payload);
      io.to(room(companyId)).emit("wa:status", payload);
      await upsertToDRF(companyId, { status: "pending_qr", last_qr_data_url: qrDataUrl });
    });

    client.on("auth_failure", async (m) => {
      console.error("auth_failure:", m);
      const payload = { status: "disconnected_auth", detail: m };
      statuses.set(companyId, payload);
      io.to(room(companyId)).emit("wa:status", payload);
      await upsertToDRF(companyId, { status: "disconnected_auth" });
    });

    client.on("ready", async () => {
      const payload = { status: "connected" };
      statuses.set(companyId, payload);
      io.to(room(companyId)).emit("wa:status", payload);
      await upsertToDRF(companyId, { status: "connected", last_qr_data_url: null });
    });

    client.on("loading_screen", (pct, msg) => console.log(`WA loading ${pct}% - ${msg}`));
    client.on("change_state", s => console.log(`WA state (${companyId}):`, s));

    client.on("disconnected", async (reason) => {
      console.error("WA disconnected:", reason);
      const payload = { status: "disconnected", reason };
      statuses.set(companyId, payload);
      io.to(room(companyId)).emit("wa:status", payload);
      await upsertToDRF(companyId, { status: "disconnected" });
      try { await client.destroy(); } catch {}
      clients.delete(companyId);
    });

    // входящие/исходящие сообщения
    client.on("message", async (msg) => {
      // поднимем чат в списке (и сообщим его метаданные фронту)
      try {
        const chat = await msg.getChat();
        io.to(room(companyId)).emit("wa:chat-upsert", {
          id: chat.id._serialized,
          name: chat.name || chat.id.user || chat.id._serialized,
          isGroup: chat.isGroup
        });
      } catch {}

      io.to(room(companyId)).emit("wa:message", {
        id: msg.id?._serialized,
        from: msg.from,
        body: msg.body,
        timestamp: msg.timestamp,
        ack: msg.ack,
        fromMe: msg.fromMe,
        type: msg.type,          // 'chat','image','video','audio','ptt','document',...
        hasMedia: !!msg.hasMedia
      });
    });

    client.on("message_ack", (msg, ack) => {
      io.to(room(companyId)).emit("wa:ack", { id: msg.id._serialized, ack });
    });

    try {
      await client.initialize(); // если сессия есть — сразу 'ready'
    } catch (e) {
      console.error("WA initialize error:", e?.message || e);
      const payload = { status: "disconnected", error: "init_failed" };
      statuses.set(companyId, payload);
      io.to(room(companyId)).emit("wa:status", payload);
      clientBoot.delete(companyId);
      throw e;
    }

    clients.set(companyId, client);
    clientBoot.delete(companyId);
    return client;
  })();

  clientBoot.set(companyId, boot);
  return boot;
}

// 4) Проверка Bearer в REST (верифицируем подпись и company_id у DRF) + кэш /me
async function verifyBearer(req, res, next) {
  try {
    const raw = (req.headers.authorization || "").replace(/^Bearer\s+/i, "");
    if (!raw) throw new Error("missing token");

    const verifyOpts = { algorithms: ["HS256"] };
    if (JWT_ISS) verifyOpts.issuer = JWT_ISS;
    if (JWT_AUD) verifyOpts.audience = JWT_AUD;
    const decoded = jwt.verify(raw, JWT_SECRET, verifyOpts); // exp проверяется

    const me = await getMeCached(raw, decoded); // company_id/права из кэша
    if (!me.company_id) throw new Error("no company_id");
    if (!me.can_view_whatsapp) throw new Error("no permission");
    req.user = { ...decoded, company_id: me.company_id, user_id: me.user_id, email: me.email };
    next();
  } catch (e) {
    return res.status(401).json({ error: "unauthorized", detail: e.message });
  }
}

// ---- helpers ----
function isValidChatId(id = "") {
  // простая проверка: личка c.us, группа g.us
  return /^\d+@c\.us$/.test(id) || /^[\w-]+@g\.us$/.test(id);
}

const sendLimiter = rateLimit({
  windowMs: 60 * 1000, // 1 минута
  max: 30,             // 30 сообщений/минуту на IP
});

// Надёжный поиск чата с ретраями и фолбэком через getChats()
async function safeGetChatById(client, chatId, { retries = 3, delayMs = 350 } = {}) {
  let lastErr;
  for (let i = 0; i <= retries; i++) {
    try {
      const chat = await client.getChatById(chatId);
      if (chat) return chat;
    } catch (e) {
      lastErr = e;
      const msg = String(e?.message || e);
      // типичный текст: "Evaluation failed: TypeError: Cannot read properties of undefined (reading 'getChat')"
      if (!/Evaluation failed|getChat|undefined/i.test(msg)) break;
    }
    // Фолбэк через список чатов — иногда он уже доступен, а одиночный вызов ещё нет.
    try {
      const all = await client.getChats();
      const found = all.find(c => c?.id?._serialized === chatId);
      if (found) return found;
    } catch {}
    if (i < retries) await new Promise(r => setTimeout(r, delayMs * (i + 1)));
  }
  throw lastErr || new Error('chat_not_found');
}

// Надёжная загрузка медиа с ретраями
async function safeDownloadMedia(msg, { retries = 3, delayMs = 350 } = {}) {
  let lastErr;
  for (let i = 0; i <= retries; i++) {
    try {
      const media = await msg.downloadMedia(); // { data, mimetype, filename? }
      if (media && media.data && media.mimetype) return media;
      lastErr = new Error('empty_media');
    } catch (e) {
      lastErr = e;
      const s = String(e?.message || e);
      if (!/Evaluation failed|undefined|protocol error/i.test(s)) break;
    }
    if (i < retries) await new Promise(r => setTimeout(r, delayMs * (i + 1)));
  }
  throw lastErr || new Error('download_failed');
}

// ---- REST API ----
app.get("/healthz", (_, res) => res.json({ ok: true }));

app.post("/api/start", verifyBearer, async (req, res) => {
  const companyId = req.user.company_id;
  try {
    await ensureClient(companyId);
    res.json({ ok: true, status: statuses.get(companyId) || null });
  } catch (e) {
    res.status(500).json({ error: "wa_init_failed", detail: e.message });
  }
});

app.get("/api/chats", verifyBearer, async (req, res) => {
  const client = clients.get(req.user.company_id);
  if (!client) return res.status(400).json({ error: "not_started" });
  try {
    const chats = await client.getChats();
    res.json(chats.map(c => ({
      id: c.id._serialized,
      name: c.name || c.id.user || c.id._serialized,
      isGroup: c.isGroup
    })));
  } catch (e) {
    console.error("getChats error:", e?.message || e);
    res.status(500).json({ error: "chats_fetch_failed" });
  }
});

// Сообщения чата: уважает ?limit= и устойчиво к WA-инъекции
app.get("/api/messages/:chatId", verifyBearer, async (req, res) => {
  const client = clients.get(req.user.company_id);
  if (!client) return res.status(400).json({ error: "not_started" });

  const chatIdRaw = req.params.chatId || "";
  const chatId = decodeURIComponent(chatIdRaw);
  const limit = Math.min(500, Math.max(1, Number(req.query.limit) || 50));

  try {
    const chat = await safeGetChatById(client, chatId);
    const msgs = await chat.fetchMessages({ limit });
    res.json(msgs.map(m => ({
      id: m.id?._serialized,
      from: m.from,
      body: m.body,
      timestamp: m.timestamp,
      ack: m.ack,
      fromMe: m.fromMe,
      type: m.type,
      hasMedia: !!m.hasMedia
    })));
  } catch (e) {
    const msg = String(e?.message || e);
    if (/chat_not_found/i.test(msg)) {
      return res.status(404).json({ error: "chat_not_found", chatId });
    }
    console.error("messages fetch error:", msg);
    return res.status(500).json({ error: "messages_fetch_failed", detail: msg });
  }
});

// Загрузка медиа по messageId (ленивая подгрузка на фронте) с ретраями
app.get("/api/messages/media/:messageId", verifyBearer, async (req, res) => {
  const client = clients.get(req.user.company_id);
  if (!client) return res.status(400).json({ error: "not_started" });

  const messageId = decodeURIComponent(req.params.messageId || "");

  try {
    const msg = await client.getMessageById(messageId);
    if (!msg) return res.status(404).json({ error: "not_found" });

    const type = msg.type || "";
    const maybeHasMedia =
      !!msg.hasMedia ||
      ["image", "video", "audio", "ptt", "document", "sticker", "voice"].includes(type);

    if (!maybeHasMedia) return res.status(400).json({ error: "no_media", type });

    try {
      const media = await safeDownloadMedia(msg);
      const dataUrl = `data:${media.mimetype};base64,${media.data}`;
      return res.json({ ok: true, mimetype: media.mimetype, filename: media.filename || null, dataUrl });
    } catch (e) {
      const detail = String(e?.message || e);
      return res.status(502).json({ error: "download_failed", type, hasMedia: !!msg.hasMedia, detail });
    }
  } catch (e) {
    console.error("media fetch error:", e?.message || e);
    res.status(500).json({ error: "media_fetch_failed" });
  }
});

app.post("/api/send", verifyBearer, sendLimiter, async (req, res) => {
  const client = clients.get(req.user.company_id);
  if (!client) return res.status(400).json({ error: "not_started" });

  const { to, message } = req.body || {};
  if (!to || !message) return res.status(400).json({ error: "bad_request" });
  if (!isValidChatId(to)) return res.status(400).json({ error: "invalid_chat_id" });
  if (String(message).length > 5000) return res.status(400).json({ error: "message_too_long" });

  try {
    const msg = await client.sendMessage(to, message);
    res.json({ ok: true, id: msg?.id?._serialized || null });
  } catch (e) {
    console.error("send text error:", e?.message || e);
    res.status(502).json({ error: "send_failed" });
  }
});

// Отправка медиа (фото/видео/аудио/документы)
app.post("/api/send-media", verifyBearer, sendLimiter, async (req, res) => {
  const client = clients.get(req.user.company_id);
  if (!client) return res.status(400).json({ error: "not_started" });

  const { to, filename, mimetype, dataBase64, caption, voice } = req.body || {};
  if (!to || !dataBase64 || !mimetype) return res.status(400).json({ error: "bad_request" });
  if (!isValidChatId(to)) return res.status(400).json({ error: "invalid_chat_id" });

  // грубая проверка полезной нагрузки (до ~16 МБ)
  const approxBytes = (String(dataBase64).length * 3) / 4;
  if (approxBytes > 16 * 1024 * 1024) return res.status(413).json({ error: "payload_too_large" });

  try {
    const media = new MessageMedia(mimetype, dataBase64, filename || "file");
    const options = {};
    if (mimetype.startsWith("audio/") && voice === true) options.sendAudioAsVoice = true;
    if (caption) options.caption = caption;

    const msg = await client.sendMessage(to, media, options);
    res.json({ ok: true, id: msg?.id?._serialized || null });
  } catch (e) {
    console.error("send media error:", e?.message || e);
    res.status(502).json({ error: "send_media_failed" });
  }
});

// ---- Socket.IO (JWT в handshake, company_id узнаём у DRF /whatsapp/me/ с кэшем) ----
io.use(async (socket, next) => {
  try {
    const token = socket.handshake.auth?.token;
    if (!token) throw new Error("missing token");
    const verifyOpts = { algorithms: ["HS256"] };
    if (JWT_ISS) verifyOpts.issuer = JWT_ISS;
    if (JWT_AUD) verifyOpts.audience = JWT_AUD;
    const decoded = jwt.verify(token, JWT_SECRET, verifyOpts); // подпись/exp
    const me = await getMeCached(token, decoded);
    if (!me.company_id) throw new Error("no company_id");
    if (!me.can_view_whatsapp) throw new Error("no permission");
    socket.user = { company_id: me.company_id, user_id: me.user_id, email: me.email };
    next();
  } catch (err) {
    console.error("WS auth failed:", err.message);
    next(new Error("unauthorized"));
  }
});

function scheduleCleanup(companyId, minutes = IDLE_CLEANUP_MINUTES) {
  const ms = Math.max(1, minutes) * 60 * 1000;
  clearTimeout(idleTimers.get(companyId));
  idleTimers.set(companyId, setTimeout(async () => {
    try { await clients.get(companyId)?.destroy(); } catch {}
    clients.delete(companyId);
    statuses.delete(companyId);
    idleTimers.delete(companyId);
    console.log(`Cleaned up WA client for company ${companyId}`);
  }, ms));
}

io.on("connection", async (socket) => {
  const companyId = socket.user.company_id;
  socket.join(room(companyId));
  clearTimeout(idleTimers.get(companyId));

  // отдать текущий статус
  const current = statuses.get(companyId);
  if (current) socket.emit("wa:status", current);

  // автоподъём клиента
  try {
    await ensureClient(companyId);
    socket.emit("joined", { ok: true });
  } catch (e) {
    socket.emit("wa:status", { status: "disconnected", error: "init_failed" });
  }

  socket.on("disconnect", () => {
    const size = io.sockets.adapter.rooms.get(room(companyId))?.size || 0;
    if (size === 0) scheduleCleanup(companyId);
  });
});

// ---- graceful shutdown ----
async function shutdown() {
  console.log("Shutting down...");
  for (const c of clients.values()) { try { await c.destroy(); } catch {} }
  server.close(() => process.exit(0));
}
process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);

// ---- старт ----
server.listen(PORT, () => console.log(`WA service (local) listening on http://localhost:${PORT}`));
