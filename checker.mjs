import * as baileys from "@whiskeysockets/baileys";
import pino from "pino";

const makeWASocket = baileys.default?.default || baileys.default || baileys.makeWASocket;
const {
  Browsers,
  DisconnectReason,
  BufferJSON,
  initAuthCreds,
  proto,
  fetchLatestBaileysVersion
} = baileys;

const BOT_TOKEN = String(process.env.BOT_TOKEN || "").trim();
const ADMIN_ID = String(process.env.ADMIN_CHAT_ID || "").trim();
const UPSTASH_URL = String(process.env.UPSTASH_REDIS_REST_URL || "").trim();
const UPSTASH_TOKEN = String(process.env.UPSTASH_REDIS_REST_TOKEN || "").trim();

const CHK_QUEUE_KEY = "cloud:chk_queue";
const CHK_LOCK_KEY = "cloud:chk_worker_lock";
const CHK_DAILY_LIMIT_PREFIX = "cloud:daily_limit_chk:";
const CHK_BONUS_PREFIX = "cloud:chk_bonus:";
const WA_SESS_PREFIX = "cloud:wa_sess:";
const WA_LINKED_PREFIX = "cloud:wa_linked:";

const STATS_TTL_SEC = 3456000;
const SESSION_TTL_SEC = 2592000;
const MAX_TASKS_PER_RUN = 20;
const MAX_RUNTIME_MS = 270000;
const MAX_CREATED_BATCH = 100;
const MAX_DP_BATCH = 30;

const silentLogger = pino({ level: "silent" });
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const escapeHtml = (s) =>
  String(s || "").replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");

function getTodayKey() {
  return new Date().toISOString().slice(0, 10);
}

async function redisCommand(commandArray) {
  const res = await fetch(UPSTASH_URL, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${UPSTASH_TOKEN}`,
      "Content-Type": "application/json"
    },
    body: JSON.stringify(commandArray)
  });
  if (!res.ok) throw new Error(`Redis HTTP ${res.status}`);
  return (await res.json()).result;
}

async function sendTelegram(chatId, text) {
  if (!BOT_TOKEN || !chatId) return false;
  try {
    const r = await fetch(`https://api.telegram.org/bot${BOT_TOKEN}/sendMessage`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        chat_id: String(chatId),
        text,
        parse_mode: "HTML",
        disable_web_page_preview: true
      })
    });
    const d = await r.json().catch(() => null);
    return Boolean(d?.ok);
  } catch {
    return false;
  }
}

async function sendTelegramDocument(chatId, filename, content, caption = "") {
  if (!BOT_TOKEN || !chatId) return false;
  try {
    const form = new FormData();
    form.append("chat_id", String(chatId));
    if (caption) {
      form.append("caption", caption);
      form.append("parse_mode", "HTML");
    }
    form.append("document", new Blob([content], { type: "text/plain;charset=utf-8" }), filename);
    const r = await fetch(`https://api.telegram.org/bot${BOT_TOKEN}/sendDocument`, {
      method: "POST",
      body: form
    });
    const d = await r.json().catch(() => null);
    return Boolean(d?.ok);
  } catch {
    return false;
  }
}

async function refundCheckerQuota(task) {
  const chatId = String(task.chatId || "");
  if (!chatId || chatId === ADMIN_ID) return;
  const fromDaily = Number(task.chargedFromDaily) || 0;
  const fromBonus = Number(task.chargedFromBonus) || 0;
  if (fromDaily > 0) {
    const key = `${CHK_DAILY_LIMIT_PREFIX}${chatId}`;
    const cur = Number(await redisCommand(["GET", key]).catch(() => 0)) || 0;
    const next = Math.max(0, cur - fromDaily);
    if (next <= 0) await redisCommand(["DEL", key]).catch(() => {});
    else await redisCommand(["DECRBY", key, String(fromDaily)]).catch(() => {});
  }
  if (fromBonus > 0) {
    await redisCommand(["INCRBY", `${CHK_BONUS_PREFIX}${chatId}`, String(fromBonus)]).catch(() => {});
  }
}

async function recordCheckerStats(checkedCount, createdCount, dpCount = 0) {
  const today = getTodayKey();
  const kChecked = `cloud:chk_stats:checked:${today}`;
  const kCreated = `cloud:chk_stats:created:${today}`;
  const kDp = `cloud:chk_stats:dp:${today}`;
  const ops = [
    redisCommand(["INCRBY", kChecked, String(checkedCount)]).catch(() => {}),
    redisCommand(["EXPIRE", kChecked, STATS_TTL_SEC]).catch(() => {}),
    redisCommand(["INCRBY", "cloud:chk_stats:all_time_checked", String(checkedCount)]).catch(() => {})
  ];
  if (createdCount > 0) {
    ops.push(
      redisCommand(["INCRBY", kCreated, String(createdCount)]).catch(() => {}),
      redisCommand(["EXPIRE", kCreated, STATS_TTL_SEC]).catch(() => {}),
      redisCommand(["INCRBY", "cloud:chk_stats:all_time_created", String(createdCount)]).catch(() => {})
    );
  }
  if (dpCount > 0) {
    ops.push(
      redisCommand(["INCRBY", kDp, String(dpCount)]).catch(() => {}),
      redisCommand(["EXPIRE", kDp, STATS_TTL_SEC]).catch(() => {})
    );
  }
  await Promise.all(ops);
}

async function loadRedisAuthState(chatId, fresh = false) {
  const sessKey = `${WA_SESS_PREFIX}${chatId}`;
  let data = { creds: initAuthCreds(), keys: {} };

  if (!fresh) {
    const raw = await redisCommand(["GET", sessKey]).catch(() => null);
    if (!raw) return null;
    try {
      const parsed = JSON.parse(raw, BufferJSON.reviver);
      if (parsed && parsed.creds) {
        data = { creds: parsed.creds, keys: parsed.keys || {} };
      } else {
        return null;
      }
    } catch {
      return null;
    }
  }

  let dirty = fresh;
  let saveTimer = null;

  const flushSave = async () => {
    if (saveTimer) {
      clearTimeout(saveTimer);
      saveTimer = null;
    }
    if (!dirty) return;
    dirty = false;
    const serialized = JSON.stringify(data, BufferJSON.replacer);
    await redisCommand(["SET", sessKey, serialized, "EX", String(SESSION_TTL_SEC)]).catch(() => {});
  };

  const scheduleSave = () => {
    dirty = true;
    if (saveTimer) return;
    saveTimer = setTimeout(() => {
      saveTimer = null;
      flushSave().catch(() => {});
    }, 600);
  };

  const state = {
    creds: data.creds,
    keys: {
      get: async (type, ids) => {
        const result = {};
        const bucket = data.keys[type] || {};
        for (const id of ids) {
          let val = bucket[id];
          if (type === "app-state-sync-key" && val) {
            val = proto.Message.AppStateSyncKeyData.fromObject(val);
          }
          if (val !== undefined) result[id] = val;
        }
        return result;
      },
      set: async (updates) => {
        for (const category of Object.keys(updates)) {
          if (!data.keys[category]) data.keys[category] = {};
          for (const id of Object.keys(updates[category])) {
            const val = updates[category][id];
            if (val) data.keys[category][id] = val;
            else delete data.keys[category][id];
          }
        }
        scheduleSave();
      }
    }
  };

  return { state, saveCreds: scheduleSave, flushSave, sessKey };
}

function closeSocketSafely(sock) {
  if (!sock) return;
  try {
    sock.ev.removeAllListeners();
  } catch {}
  try {
    sock.ws?.close();
  } catch {}
  try {
    sock.end(undefined);
  } catch {}
}

let cachedWaVersion = null;
async function getWaVersion() {
  if (cachedWaVersion) return cachedWaVersion;
  try {
    const { version } = await fetchLatestBaileysVersion();
    if (Array.isArray(version) && version.length === 3) {
      cachedWaVersion = version;
      return version;
    }
  } catch {}
  return [2, 3000, 1015901307];
}
async function handlePairTask(task) {
  const chatId = String(task.chatId || "");
  const cleanDigits = String(task.phone || "").replace(/\D/g, "");
  if (!chatId || cleanDigits.length < 7 || cleanDigits.length > 15) return;

  await redisCommand(["DEL", `${WA_SESS_PREFIX}${chatId}`, `${WA_LINKED_PREFIX}${chatId}`]).catch(() => {});
  const auth = await loadRedisAuthState(chatId, true);
  const version = await getWaVersion();

  let codeSent = false;
  let pairedOk = false;
  let restarts = 0;

  const connectOnce = () =>
    new Promise((resolve) => {
      let settled = false;
      let sock = null;
      let fallbackTimer = null;
      let timeoutTimer = null;

      const finish = (outcome) => {
        if (settled) return;
        settled = true;
        if (fallbackTimer) clearTimeout(fallbackTimer);
        if (timeoutTimer) clearTimeout(timeoutTimer);
        closeSocketSafely(sock);
        resolve(outcome);
      };

      sock = makeWASocket({
        version,
        auth: auth.state,
        logger: silentLogger,
        printQRInTerminal: false,
        browser: Browsers.ubuntu("Chrome"),
        syncFullHistory: false,
        markOnlineOnConnect: false,
        generateHighQualityLinkPreview: false,
        shouldSyncHistoryMessage: () => false
      });

      sock.ev.on("creds.update", auth.saveCreds);

      const triggerCode = async () => {
        if (codeSent || settled || sock.authState.creds.registered) return;
        codeSent = true;
        try {
          await sleep(1200);
          const rawCode = await sock.requestPairingCode(cleanDigits);
          const formatted = String(rawCode || "").replace(/(.{4})(.{4})/, "$1-$2");
          await sendTelegram(
            chatId,
            `🔗 <b>𝐖𝐇𝐀𝐓𝐒𝐀𝐏𝐏 𝐏𝐀𝐈𝐑𝐈𝐍𝐆 𝐂𝐎𝐃𝐄</b>\n` +
              `──────────────────────────\n` +
              `🔑 <b>Code (Tap to copy):</b> <code>${escapeHtml(formatted)}</code>\n` +
              `📱 <b>Number:</b> <code>+${escapeHtml(cleanDigits)}</code>\n\n` +
              `<b>01 │</b> WhatsApp kholein → <b>Linked Devices</b>\n` +
              `<b>02 │</b> <b>Link a Device</b> → <b>Link with phone number</b>\n` +
              `<b>03 │</b> Yeh 8-digit code <b>90 seconds</b> ke andar lagayein.\n\n` +
              `⚠️ <i>Tip: Checking ke liye spare WhatsApp number use karna behtar hai.</i>`
          );
        } catch {
          finish("code_error");
        }
      };

      fallbackTimer = setTimeout(() => {
        triggerCode();
      }, 3500);

      timeoutTimer = setTimeout(() => {
        finish("timeout");
      }, 95000);

      sock.ev.on("connection.update", async (update) => {
        const { connection, lastDisconnect, qr } = update;
        if (qr && !codeSent) {
          triggerCode();
        }
        if (connection === "open") {
          pairedOk = true;
          await sleep(1500);
          await auth.flushSave();
          finish("open");
          return;
        }
        if (connection === "close") {
          const statusCode = lastDisconnect?.error?.output?.statusCode;
          await auth.flushSave();
          if (statusCode === DisconnectReason.restartRequired || statusCode === 515) {
            finish("restart");
          } else if (statusCode === DisconnectReason.loggedOut || statusCode === 401) {
            finish("logged_out");
          } else {
            finish("closed");
          }
        }
      });
    });

  let result = await connectOnce();
  while (result === "restart" && restarts < 2) {
    restarts++;
    await sleep(1000);
    result = await connectOnce();
  }

  if (pairedOk || result === "open") {
    await auth.flushSave();
    await redisCommand(["SET", `${WA_LINKED_PREFIX}${chatId}`, `+${cleanDigits}`, "EX", String(SESSION_TTL_SEC)]).catch(() => {});
    await sendTelegram(
      chatId,
      `✅ <b>𝐖𝐇𝐀𝐓𝐒𝐀𝐏𝐏 𝐒𝐔𝐂𝐂𝐄𝐒𝐒𝐅𝐔𝐋𝐋𝐘 𝐋𝐈𝐍𝐊𝐄𝐃!</b>\n` +
        `──────────────────────────\n` +
        `📱 <b>Linked:</b> <code>+${escapeHtml(cleanDigits)}</code>\n\n` +
        `Ab aap menu se use kar sakte hain:\n` +
        `• ✅ <b>Created Check:</b> <code>/check</code> (max 100)\n` +
        `• 🖼️ <b>DP Check:</b> <code>/dpcheck</code> (max 30)\n` +
        `• 🔓 <b>Unlink anytime:</b> <code>/unlink</code>`
    );
  } else {
    await redisCommand(["DEL", `${WA_SESS_PREFIX}${chatId}`, `${WA_LINKED_PREFIX}${chatId}`]).catch(() => {});
    const reason =
      result === "code_error"
        ? "Pairing code generate nahi ho saka. Number format (+92XXXXXXXXXX) check karein."
        : "90 seconds mein code enter nahi hua ya connection close ho gaya.";
    await sendTelegram(
      chatId,
      `❌ <b>𝐏𝐀𝐈𝐑𝐈𝐍𝐆 𝐅𝐀𝐈𝐋𝐄𝐃 / 𝐄𝐗𝐏𝐈𝐑𝐄𝐃</b>\n──────────────────────────\n${reason}\n\nDobara try karne ke liye <code>/pair +92XXXXXXXXXX</code> bhejein.`
    );
  }
}

async function openExistingSocket(auth) {
  const version = await getWaVersion();
  return new Promise((resolve) => {
    let settled = false;
    let sock = null;
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      closeSocketSafely(sock);
      resolve({ ok: false, reason: "timeout" });
    }, 32000);

    sock = makeWASocket({
      version,
      auth: auth.state,
      logger: silentLogger,
      printQRInTerminal: false,
      browser: Browsers.ubuntu("Chrome"),
      syncFullHistory: false,
      markOnlineOnConnect: false,
      generateHighQualityLinkPreview: false,
      shouldSyncHistoryMessage: () => false
    });

    sock.ev.on("creds.update", auth.saveCreds);

    sock.ev.on("connection.update", async (update) => {
      const { connection, lastDisconnect } = update;
      if (connection === "open") {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        resolve({ ok: true, sock });
        return;
      }
      if (connection === "close") {
        const statusCode = lastDisconnect?.error?.output?.statusCode;
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        closeSocketSafely(sock);
        if (statusCode === DisconnectReason.loggedOut || statusCode === 401) {
          resolve({ ok: false, reason: "logged_out" });
        } else if (statusCode === DisconnectReason.restartRequired || statusCode === 515) {
          resolve({ ok: false, reason: "restart" });
        } else {
          resolve({ ok: false, reason: "closed" });
        }
      }
    });
  });
}

async function handleCheckTask(task) {
  const chatId = String(task.chatId || "");
  const isDpMode = task.action === "dp";
  const cap = isDpMode ? MAX_DP_BATCH : MAX_CREATED_BATCH;
  const rawNumbers = Array.isArray(task.numbers) ? task.numbers.slice(0, cap) : [];
  if (!chatId || !rawNumbers.length) return;

  const auth = await loadRedisAuthState(chatId, false);
  if (!auth) {
    await redisCommand(["DEL", `${WA_LINKED_PREFIX}${chatId}`]).catch(() => {});
    await refundCheckerQuota(task);
    await sendTelegram(
      chatId,
      `⚠️ <b>𝐖𝐇𝐀𝐓𝐒𝐀𝐏𝐏 𝐍𝐎𝐓 𝐋𝐈𝐍𝐊𝐄𝐃</b>\n──────────────────────────\nPehle apna WhatsApp link karein: <code>/pair +92XXXXXXXXXX</code>\n\n✅ Aapki checker limit wapis add kar di gayi hai.`
    );
    return;
  }

  let conn = await openExistingSocket(auth);
  if (!conn.ok && conn.reason === "restart") {
    await sleep(1000);
    conn = await openExistingSocket(auth);
  }

  if (!conn.ok) {
    await refundCheckerQuota(task);
    if (conn.reason === "logged_out") {
      await redisCommand(["DEL", `${WA_SESS_PREFIX}${chatId}`, `${WA_LINKED_PREFIX}${chatId}`]).catch(() => {});
      await sendTelegram(
        chatId,
        `🔓 <b>𝐖𝐇𝐀𝐓𝐒𝐀𝐏𝐏 𝐒𝐄𝐒𝐒𝐈𝐎𝐍 𝐄𝐗𝐏𝐈𝐑𝐄𝐃</b>\n──────────────────────────\nAapka linked WhatsApp disconnect ho gaya hai. Dobara link karein:\n<code>/pair +92XXXXXXXXXX</code>\n\n✅ Aapki checker limit wapis refund kar di gayi hai.`
      );
    } else {
      await sendTelegram(
        chatId,
        `⚠️ <b>𝐂𝐎𝐍𝐍𝐄𝐂𝐓𝐈𝐎𝐍 𝐓𝐈𝐌𝐄𝐎𝐔𝐓</b>\n──────────────────────────\nWhatsApp server se connect nahi ho saka. Thori der baad dobara try karein.\n\n✅ Aapki checker limit wapis refund kar di gayi hai.`
      );
    }
    return;
  }

  const sock = conn.sock;
  try {
    const digitToOriginal = new Map();
    const jids = [];
    for (const num of rawNumbers) {
      const digits = String(num || "").replace(/\D/g, "");
      if (digits.length >= 7 && digits.length <= 15 && !digitToOriginal.has(digits)) {
        digitToOriginal.set(digits, `+${digits}`);
        jids.push(`${digits}@s.whatsapp.net`);
      }
    }

    const createdList = [];
    const seenJid = new Set();

    for (let i = 0; i < jids.length; i += 25) {
      const chunk = jids.slice(i, i + 25);
      const res = await sock.onWhatsApp(...chunk).catch(() => []);
      if (Array.isArray(res)) {
        for (const item of res) {
          if (item?.exists && item.jid && !seenJid.has(item.jid)) {
            seenJid.add(item.jid);
            const jidDigits = String(item.jid).split("@")[0].split(":")[0].replace(/\D/g, "");
            const displayNum = digitToOriginal.get(jidDigits) || `+${jidDigits}`;
            createdList.push({ jid: item.jid, number: displayNum });
          }
        }
      }
      if (i + 25 < jids.length) await sleep(450);
    }

    if (!isDpMode) {
      await recordCheckerStats(jids.length, createdList.length, 0);
      if (!createdList.length) {
        await sendTelegram(
          chatId,
          `✅ <b>𝐂𝐑𝐄𝐀𝐓𝐄𝐃 𝐂𝐇𝐄𝐂𝐊 𝐂𝐎𝐌𝐏𝐋𝐄𝐓𝐄</b>\n` +
            `──────────────────────────\n` +
            `📊 <b>Checked:</b> <code>${jids.length} Numbers</code>\n` +
            `🟢 <b>Created Found:</b> <code>0</code>\n\n` +
            `<i>In mein se koi bhi number WhatsApp par created nahi mila.</i>`
        );
      } else {
        const allLines = createdList.map((x) => x.number);
        const preview = allLines.slice(0, 60).join("\n");
        const moreNote =
          allLines.length > 60
            ? `\n\n📄 <i>Poori list (${allLines.length} numbers) neeche TXT file mein bhej di gayi hai.</i>`
            : "";
        await sendTelegram(
          chatId,
          `✅ <b>𝐂𝐑𝐄𝐀𝐓𝐄𝐃 𝐍𝐔𝐌𝐁𝐄𝐑𝐒 𝐅𝐎𝐔𝐍𝐃</b>\n` +
            `──────────────────────────\n` +
            `📊 <b>Checked:</b> <code>${jids.length}</code> | 🟢 <b>Created:</b> <code>${allLines.length}</code>\n\n` +
            `<code>${escapeHtml(preview)}</code>${moreNote}`
        );
        if (allLines.length > 25) {
          await sendTelegramDocument(
            chatId,
            `created-numbers-${getTodayKey()}.txt`,
            allLines.join("\n"),
            `📄 <b>Created Numbers (${allLines.length})</b>`
          );
        }
      }
    } else {
      const withDp = [];
      let withoutDpCount = 0;

      for (let i = 0; i < createdList.length; i++) {
        const entry = createdList[i];
        try {
          const url = await sock.profilePictureUrl(entry.jid, "preview");
          if (url) withDp.push(entry.number);
          else withoutDpCount++;
        } catch {
          withoutDpCount++;
        }
        if (i + 1 < createdList.length) await sleep(850);
      }

      await recordCheckerStats(jids.length, createdList.length, withDp.length);

      if (!withDp.length) {
        await sendTelegram(
          chatId,
          `🖼️ <b>𝐃𝐏 𝐂𝐇𝐄𝐂𝐊 𝐂𝐎𝐌𝐏𝐋𝐄𝐓𝐄</b>\n` +
            `──────────────────────────\n` +
            `📊 <b>Checked:</b> <code>${jids.length}</code> | 🟢 <b>Created:</b> <code>${createdList.length}</code>\n` +
            `🖼️ <b>With DP:</b> <code>0</code> | 👤 <b>No DP / Hidden:</b> <code>${withoutDpCount}</code>\n\n` +
            `<i>Kisi bhi created number par public DP show nahi hui.</i>`
        );
      } else {
        await sendTelegram(
          chatId,
          `🖼️ <b>𝐃𝐏 𝐂𝐇𝐄𝐂𝐊 𝐑𝐄𝐒𝐔𝐋𝐓</b>\n` +
            `──────────────────────────\n` +
            `📊 <b>Checked:</b> <code>${jids.length}</code> | 🟢 <b>Created:</b> <code>${createdList.length}</code>\n` +
            `🖼️ <b>With DP:</b> <code>${withDp.length}</code> | 👤 <b>No DP / Hidden:</b> <code>${withoutDpCount}</code>\n\n` +
            `<b>🖼️ DP Lagi Hui Numbers:</b>\n<code>${escapeHtml(withDp.join("\n"))}</code>`
        );
      }
    }
  } catch {
    await refundCheckerQuota(task);
    await sendTelegram(
      chatId,
      `⚠️ <b>𝐂𝐇𝐄𝐂𝐊𝐈𝐍𝐆 𝐄𝐑𝐑𝐎𝐑</b>\n──────────────────────────\nCheck karte waqt temporary masla aaya. Aapki checker limit wapis refund kar di gayi hai, dobara try karein.`
    );
  } finally {
    await auth.flushSave();
    closeSocketSafely(sock);
  }
}

async function processRawJob(raw) {
  let task = null;
  try {
    task = typeof raw === "string" ? JSON.parse(raw) : raw;
  } catch {
    return;
  }
  if (!task || !task.action || !task.chatId) return;

  if (task.action === "pair") {
    await handlePairTask(task);
  } else if (task.action === "created" || task.action === "dp") {
    await handleCheckTask(task);
  }
}

async function main() {
  if (!UPSTASH_URL || !UPSTASH_TOKEN || !BOT_TOKEN) {
    throw new Error("Required secrets missing");
  }
  console.log("[CHK] Worker started");
  const startMs = Date.now();
  await redisCommand(["SET", CHK_LOCK_KEY, "1", "EX", "300"]);
  let processed = 0;

  try {
    while (processed < MAX_TASKS_PER_RUN && Date.now() - startMs < MAX_RUNTIME_MS) {
      await redisCommand(["EXPIRE", CHK_LOCK_KEY, "300"]).catch(() => {});
      const raw = await redisCommand(["LPOP", CHK_QUEUE_KEY]);
      if (!raw) {
        let found = null;
        for (let i = 0; i < 2; i++) {
          await sleep(2500);
          found = await redisCommand(["LPOP", CHK_QUEUE_KEY]);
          if (found) break;
        }
        if (!found) break;
        await processRawJob(found);
        processed++;
        continue;
      }
      await processRawJob(raw);
      processed++;
    }
  } finally {
    await redisCommand(["DEL", CHK_LOCK_KEY]).catch(() => {});
  }

  console.log(`[CHK] Worker finished. Jobs: ${processed}`);
}

main().catch(async () => {
  await redisCommand(["DEL", CHK_LOCK_KEY]).catch(() => {});
  console.error("[CHK] Worker crashed");
  process.exit(1);
});
