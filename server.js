const express = require("express");
const http = require("http");
const cors = require("cors");
const fs = require("fs");
const path = require("path");
const mongoose = require("mongoose");
const { Server } = require("socket.io");

const app = express();
app.use(cors());
app.use(express.json({ limit: "64kb" }));

const PORT = process.env.PORT || 3000;
const OWNER_SECRET = process.env.OWNER_SECRET || "2026";
const MONGODB_URI = process.env.MONGODB_URI || "";
const HOUSE_COMMISSION = 0.20;
const LOBBY_SECONDS = 30;
const DRAW_INTERVAL_MS = 4000;
const MIN_DEPOSIT = 10;
const MIN_WITHDRAW = 10;
const MAX_CARDS_PER_PLAYER = 2;

const DATA_DIR = path.join(__dirname, "data");
const STATE_FILE = path.join(DATA_DIR, "state.json");

const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"]
  }
});

/* ==========================================================
   MONGODB SCHEMAS & MODELS
   ========================================================== */
const userSchema = new mongoose.Schema(
  {
    phone: { type: String, required: true, unique: true, index: true },
    name: { type: String, default: "Player" },
    balance: { type: Number, default: 0 },
    gamesPlayed: { type: Number, default: 0 },
    gamesWon: { type: Number, default: 0 },
    totalWon: { type: Number, default: 0 }
  },
  { timestamps: true }
);

const usedTxRefSchema = new mongoose.Schema(
  {
    refCode: { type: String, required: true, unique: true, uppercase: true, index: true },
    phone: { type: String, required: true },
    amount: { type: Number, required: true }
  },
  { timestamps: true }
);

const UserModel = mongoose.models.User || mongoose.model("User", userSchema);
const UsedTxRefModel = mongoose.models.UsedTxRef || mongoose.model("UsedTxRef", usedTxRefSchema);

let dbConnected = false;

const users = new Map();          // phone -> { phone, name, balance, gamesPlayed, gamesWon, totalWon }
const usedTxRefs = new Set();     // uppercase transaction IDs
const socketToPlayer = new Map(); // socket.id -> { phone, round }

function saveStateToDisk() {
  try {
    if (!fs.existsSync(DATA_DIR)) {
      fs.mkdirSync(DATA_DIR, { recursive: true });
    }
    const payload = {
      users: Array.from(users.values()),
      usedTxRefs: Array.from(usedTxRefs),
      round: roundState.round,
      stake: roundState.stake
    };
    fs.writeFileSync(STATE_FILE, JSON.stringify(payload, null, 2), "utf8");
  } catch (err) {
    console.error("Failed to save backup state:", err.message);
  }
}

function loadStateFromDisk() {
  try {
    if (!fs.existsSync(STATE_FILE)) return;
    const raw = fs.readFileSync(STATE_FILE, "utf8");
    const data = JSON.parse(raw);
    if (Array.isArray(data.users)) {
      for (const u of data.users) {
        if (u && u.phone) {
          users.set(String(u.phone), {
            phone: String(u.phone),
            name: String(u.name || "Player"),
            balance: Number(u.balance) || 0,
            gamesPlayed: Number(u.gamesPlayed) || 0,
            gamesWon: Number(u.gamesWon) || 0,
            totalWon: Number(u.totalWon) || 0
          });
        }
      }
    }
    if (Array.isArray(data.usedTxRefs)) {
      data.usedTxRefs.forEach((ref) => usedTxRefs.add(String(ref).toUpperCase()));
    }
    if (typeof data.round === "number" && data.round >= 1) {
      roundState.round = data.round;
    }
    if (typeof data.stake === "number" && data.stake >= 1) {
      roundState.stake = data.stake;
    }
  } catch (err) {
    console.error("Failed to load backup state:", err.message);
  }
}

async function syncFromMongoToCache() {
  if (!dbConnected) return;
  try {
    const [dbUsers, dbRefs] = await Promise.all([
      UserModel.find({}).lean(),
      UsedTxRefModel.find({}).lean()
    ]);

    for (const u of dbUsers) {
      if (u && u.phone) {
        users.set(String(u.phone), {
          phone: String(u.phone),
          name: String(u.name || "Player"),
          balance: Number(u.balance) || 0,
          gamesPlayed: Number(u.gamesPlayed) || 0,
          gamesWon: Number(u.gamesWon) || 0,
          totalWon: Number(u.totalWon) || 0
        });
      }
    }

    for (const r of dbRefs) {
      if (r && r.refCode) {
        usedTxRefs.add(String(r.refCode).toUpperCase());
      }
    }
  } catch (err) {
    console.error("Failed to sync from MongoDB:", err.message);
  }
}

async function connectMongoDB() {
  if (!MONGODB_URI) {
    console.warn("MONGODB_URI is not set. Running with local memory + state.json backup.");
    return false;
  }
  try {
    await mongoose.connect(MONGODB_URI);
    dbConnected = true;
    console.log("Connected to MongoDB successfully.");
    await syncFromMongoToCache();
    return true;
  } catch (err) {
    dbConnected = false;
    console.error("MongoDB connection error:", err.message);
    return false;
  }
}

async function persistUserRecord(userObj) {
  if (!userObj || !userObj.phone) return;
  users.set(userObj.phone, userObj);
  saveStateToDisk();

  if (dbConnected) {
    try {
      await UserModel.findOneAndUpdate(
        { phone: userObj.phone },
        {
          $set: {
            phone: userObj.phone,
            name: userObj.name,
            balance: Number(userObj.balance) || 0,
            gamesPlayed: Number(userObj.gamesPlayed) || 0,
            gamesWon: Number(userObj.gamesWon) || 0,
            totalWon: Number(userObj.totalWon) || 0
          }
        },
        { upsert: true, new: true }
      );
    } catch (err) {
      console.error("Failed to persist user to MongoDB:", err.message);
    }
  }
}

let roundState = {
  round: 1,
  stake: 10,
  phase: "LOBBY", // "LOBBY" | "PLAYING" | "ENDED"
  paused: false,
  isSettlingWinner: false,
  drawMode: "AUTO",
  timeLeft: LOBBY_SECONDS,
  reservedCards: new Map(), // ticketId -> { phone, name, socketId }
  takenTickets: new Set(),
  roundPlayers: new Map(), // ticketId -> { phone, name, socketId }
  drawnNumbers: [],
  drawTimer: null,
  startDelayTimer: null,
  lobbyTimer: null,
  nextRoundTimer: null
};

loadStateFromDisk();

function isValidPhone(phone) {
  return /^(?:\+?251|0)?[79]\d{8}$/.test(String(phone || "").replace(/\s+/g, ""));
}

function getOrCreateUser(phone, name = "Player") {
  const clean = String(phone || "").trim().replace(/\s+/g, "");
  if (!users.has(clean)) {
    users.set(clean, {
      phone: clean,
      name: (name || "Player").trim().slice(0, 20),
      balance: 0,
      gamesPlayed: 0,
      gamesWon: 0,
      totalWon: 0
    });
  } else if (name && String(name).trim()) {
    users.get(clean).name = String(name).trim().slice(0, 20);
  }
  return users.get(clean);
}

async function fetchFreshUser(phone, name = "Player") {
  const clean = String(phone || "").trim().replace(/\s+/g, "");
  if (dbConnected && isValidPhone(clean)) {
    try {
      const doc = await UserModel.findOne({ phone: clean }).lean();
      if (doc) {
        const mapped = {
          phone: String(doc.phone),
          name: String(doc.name || name || "Player"),
          balance: Number(doc.balance) || 0,
          gamesPlayed: Number(doc.gamesPlayed) || 0,
          gamesWon: Number(doc.gamesWon) || 0,
          totalWon: Number(doc.totalWon) || 0
        };
        users.set(clean, mapped);
        return mapped;
      }
    } catch (err) {
      console.error("Failed to fetch user from MongoDB:", err.message);
    }
  }
  return getOrCreateUser(clean, name);
}

function getReservedCountForPhone(phone) {
  let count = 0;
  for (const info of roundState.reservedCards.values()) {
    if (info.phone === phone) count++;
  }
  return count;
}

function getPrizePool() {
  const activeCount =
    roundState.phase === "LOBBY"
      ? roundState.reservedCards.size
      : roundState.takenTickets.size;
  const gross = activeCount * roundState.stake;
  return Number((gross * (1 - HOUSE_COMMISSION)).toFixed(2));
}

function broadcastLobbyUpdate() {
  const takenList =
    roundState.phase === "LOBBY"
      ? Array.from(roundState.reservedCards.keys())
      : Array.from(roundState.takenTickets);

  const uniquePhones = new Set();
  if (roundState.phase === "LOBBY") {
    for (const info of roundState.reservedCards.values()) {
      if (info.phone) uniquePhones.add(info.phone);
    }
  } else {
    for (const info of roundState.roundPlayers.values()) {
      if (info.phone) uniquePhones.add(info.phone);
    }
  }

  io.emit("lobbyUpdate", {
    round: roundState.round,
    stake: roundState.stake,
    phase: roundState.phase,
    paused: roundState.paused,
    drawMode: roundState.drawMode,
    timeLeft: roundState.timeLeft,
    takenTickets: takenList,
    playersCount: Math.max(uniquePhones.size, takenList.length > 0 ? 1 : 0),
    prizePool: getPrizePool()
  });
}

function generateCardMatrix(ticketId) {
  let seed = Number(ticketId) * 9973 + roundState.round * 131;
  function rand() {
    seed = (seed * 1664525 + 1013904223) % 4294967296;
    return seed / 4294967296;
  }

  const cols = [];
  for (let col = 0; col < 5; col++) {
    const min = col * 15 + 1;
    const max = min + 14;
    const pool = [];
    for (let n = min; n <= max; n++) pool.push(n);
    const picked = [];
    while (picked.length < 5) {
      const idx = Math.floor(rand() * pool.length);
      picked.push(pool.splice(idx, 1)[0]);
    }
    picked.sort((a, b) => a - b);
    cols.push(picked);
  }

  const grid = [];
  for (let r = 0; r < 5; r++) {
    const row = [];
    for (let c = 0; c < 5; c++) {
      row.push(r === 2 && c === 2 ? "FREE" : cols[c][r]);
    }
    grid.push(row);
  }
  return grid;
}

function isWinningCard(ticketId, drawnSet) {
  const g = generateCardMatrix(ticketId);
  const marked = g.map((row) =>
    row.map((val) => val === "FREE" || drawnSet.has(val))
  );

  for (let r = 0; r < 5; r++) {
    if (marked[r].every(Boolean)) return true;
  }
  for (let c = 0; c < 5; c++) {
    if ([0, 1, 2, 3, 4].every((r) => marked[r][c])) return true;
  }
  if ([0, 1, 2, 3, 4].every((i) => marked[i][i])) return true;
  if ([0, 1, 2, 3, 4].every((i) => marked[i][4 - i])) return true;
  if (marked[0][0] && marked[0][4] && marked[4][0] && marked[4][4]) return true;

  return false;
}

function getColLetter(num) {
  if (num <= 15) return "B";
  if (num <= 30) return "I";
  if (num <= 45) return "N";
  if (num <= 60) return "G";
  return "O";
}

function drawSingleBall() {
  if (roundState.phase !== "PLAYING" || roundState.paused || roundState.isSettlingWinner) return;
  if (roundState.drawnNumbers.length >= 75) return;

  const available = [];
  for (let n = 1; n <= 75; n++) {
    if (!roundState.drawnNumbers.includes(n)) available.push(n);
  }
  if (available.length === 0) return;

  const num = available[Math.floor(Math.random() * available.length)];
  roundState.drawnNumbers.push(num);

  io.emit("ballDrawn", {
    round: roundState.round,
    num,
    colLetter: getColLetter(num),
    ballsCount: roundState.drawnNumbers.length
  });
}

function startDrawingLoop() {
  clearInterval(roundState.drawTimer);
  if (roundState.drawMode !== "AUTO") return;
  roundState.drawTimer = setInterval(() => {
    if (roundState.phase === "PLAYING" && !roundState.paused && !roundState.isSettlingWinner) {
      drawSingleBall();
    }
  }, DRAW_INTERVAL_MS);
}

function clearRoundTimers() {
  clearInterval(roundState.lobbyTimer);
  clearInterval(roundState.drawTimer);
  clearTimeout(roundState.startDelayTimer);
  clearTimeout(roundState.nextRoundTimer);
}

async function beginGameRound() {
  clearRoundTimers();

  roundState.phase = "PLAYING";
  roundState.paused = false;
  roundState.isSettlingWinner = false;
  roundState.drawnNumbers = [];
  roundState.takenTickets.clear();
  roundState.roundPlayers.clear();

  const perPlayerCards = new Map();
  for (const [ticketId, info] of roundState.reservedCards.entries()) {
    const list = perPlayerCards.get(info.phone) || [];
    list.push({ ticketId, name: info.name, socketId: info.socketId });
    perPlayerCards.set(info.phone, list);
  }

  for (const [phone, cardList] of perPlayerCards.entries()) {
    const user = await fetchFreshUser(phone, cardList[0]?.name);
    const maxAffordableCards = Math.floor(user.balance / roundState.stake);
    const allowedCount = Math.max(0, Math.min(cardList.length, maxAffordableCards));

    const approved = cardList.slice(0, allowedCount);
    const dropped = cardList.slice(allowedCount);

    for (const item of approved) {
      roundState.takenTickets.add(item.ticketId);
      roundState.roundPlayers.set(item.ticketId, {
        phone,
        name: user.name,
        socketId: item.socketId
      });
    }

    if (allowedCount > 0) {
      const charge = Number((allowedCount * roundState.stake).toFixed(2));
      user.balance = Number((user.balance - charge).toFixed(2));
      user.gamesPlayed += 1;
      await persistUserRecord(user);
    }

    if (dropped.length > 0) {
      const droppedIds = dropped.map((d) => `#${d.ticketId}`).join(", ");
      const targetSocketId = dropped[0].socketId;
      if (targetSocketId && io.sockets.sockets.get(targetSocketId)) {
        io.to(targetSocketId).emit("errorMsg", {
          error: `በቂ ባላንስ ስላልነበረ ካርቴላ ${droppedIds} በዙር #${roundState.round} አልተካተተም።`
        });
      }
    }
  }

  roundState.reservedCards.clear();
  saveStateToDisk();

  io.emit("ownerStateSync", {
    round: roundState.round,
    startNow: true,
    paused: false,
    prizePool: getPrizePool(),
    takenTickets: Array.from(roundState.takenTickets)
  });

  roundState.startDelayTimer = setTimeout(() => {
    if (roundState.phase === "PLAYING" && !roundState.paused && !roundState.isSettlingWinner) {
      drawSingleBall();
      startDrawingLoop();
    }
  }, 2500);
}

function startLobbyCountdown() {
  clearInterval(roundState.lobbyTimer);
  roundState.timeLeft = LOBBY_SECONDS;
  broadcastLobbyUpdate();

  roundState.lobbyTimer = setInterval(() => {
    if (roundState.phase !== "LOBBY") {
      clearInterval(roundState.lobbyTimer);
      return;
    }
    roundState.timeLeft = Math.max(0, roundState.timeLeft - 1);
    broadcastLobbyUpdate();
    if (roundState.timeLeft <= 0) {
      clearInterval(roundState.lobbyTimer);
    }
  }, 1000);
}

function resetToNextLobby() {
  clearRoundTimers();

  roundState.round += 1;
  roundState.phase = "LOBBY";
  roundState.paused = false;
  roundState.isSettlingWinner = false;
  roundState.drawMode = "AUTO";
  roundState.reservedCards.clear();
  roundState.takenTickets.clear();
  roundState.roundPlayers.clear();
  roundState.drawnNumbers = [];

  saveStateToDisk();
  startLobbyCountdown();
}

app.get("/health", (req, res) => {
  res.status(200).json({
    ok: true,
    service: "ethio-bingo-server",
    dbConnected,
    round: roundState.round,
    phase: roundState.phase,
    timeLeft: roundState.timeLeft
  });
});

app.get("/api/user/:phone", async (req, res) => {
  const clean = String(req.params.phone || "").trim().replace(/\s+/g, "");
  if (!isValidPhone(clean)) {
    return res.json({
      ok: true,
      user: { phone: clean, name: "Player", balance: 0, gamesPlayed: 0, gamesWon: 0, totalWon: 0 }
    });
  }
  const u = await fetchFreshUser(clean, "Player");
  return res.json({ ok: true, user: u });
});

app.post("/api/owner/login", (req, res) => {
  const { pin } = req.body || {};
  if (String(pin || "").trim() === OWNER_SECRET) {
    return res.json({ ok: true, token: OWNER_SECRET });
  }
  return res.status(401).json({ ok: false, error: "የተሳሳተ የOwner ኮድ!" });
});

app.post("/api/verify-telebirr", async (req, res) => {
  const { phone, amount, refCode } = req.body || {};
  const cleanPhone = String(phone || "").trim().replace(/\s+/g, "");
  const cleanRef = String(refCode || "").trim().toUpperCase();
  const numAmount = Number(amount);

  if (!isValidPhone(cleanPhone)) {
    return res.status(400).json({ ok: false, error: "ትክክለኛ የስልክ ቁጥር ያስገቡ (09... / 07...)።" });
  }
  if (!cleanRef || !/^[A-Z0-9]{6,20}$/.test(cleanRef)) {
    return res.status(400).json({ ok: false, error: "ትክክለኛ የቴሌብር Transaction ID አልተገኘም።" });
  }
  if (isNaN(numAmount) || numAmount < MIN_DEPOSIT) {
    return res.status(400).json({ ok: false, error: `ዝቅተኛ deposit ${MIN_DEPOSIT} ETB ነው።` });
  }

  if (usedTxRefs.has(cleanRef)) {
    return res.status(409).json({ ok: false, error: `Transaction ID (${cleanRef}) ቀድሞ ጥቅም ላይ ውሏል።` });
  }

  if (dbConnected) {
    try {
      const existingRef = await UsedTxRefModel.findOne({ refCode: cleanRef }).lean();
      if (existingRef) {
        usedTxRefs.add(cleanRef);
        return res.status(409).json({ ok: false, error: `Transaction ID (${cleanRef}) ቀድሞ ጥቅም ላይ ውሏል።` });
      }
      await UsedTxRefModel.create({ refCode: cleanRef, phone: cleanPhone, amount: numAmount });
      usedTxRefs.add(cleanRef);

      const updatedDoc = await UserModel.findOneAndUpdate(
        { phone: cleanPhone },
        {
          $setOnInsert: { phone: cleanPhone, name: "Player", gamesPlayed: 0, gamesWon: 0, totalWon: 0 },
          $inc: { balance: numAmount }
        },
        { upsert: true, new: true }
      ).lean();

      const finalBalance = Number(updatedDoc.balance) || 0;
      const cached = getOrCreateUser(cleanPhone, updatedDoc.name);
      cached.balance = finalBalance;
      saveStateToDisk();

      return res.json({
        ok: true,
        refCode: cleanRef,
        balance: finalBalance
      });
    } catch (err) {
      if (err && err.code === 11000) {
        return res.status(409).json({ ok: false, error: `Transaction ID (${cleanRef}) ቀድሞ ጥቅም ላይ ውሏል።` });
      }
      console.error("MongoDB deposit error:", err.message);
      return res.status(500).json({ ok: false, error: "የዳታቤዝ ስህተት አጋጥሟል። እባክዎ እንደገና ይሞክሩ።" });
    }
  }

  usedTxRefs.add(cleanRef);
  const user = getOrCreateUser(cleanPhone);
  user.balance = Number((user.balance + numAmount).toFixed(2));
  saveStateToDisk();

  return res.json({
    ok: true,
    refCode: cleanRef,
    balance: user.balance
  });
});

app.post("/api/withdraw", async (req, res) => {
  const { phone, amount, account } = req.body || {};
  const cleanPhone = String(phone || account || "").trim().replace(/\s+/g, "");
  const numAmount = Number(amount);

  if (!isValidPhone(cleanPhone)) {
    return res.status(400).json({ ok: false, error: "ትክክለኛ የቴሌብር ስልክ ቁጥር ያስገቡ።" });
  }
  if (isNaN(numAmount) || numAmount < MIN_WITHDRAW) {
    return res.status(400).json({ ok: false, error: `ዝቅተኛ የማውጫ መጠን ${MIN_WITHDRAW} ETB ነው።` });
  }

  if (dbConnected) {
    try {
      const updatedDoc = await UserModel.findOneAndUpdate(
        { phone: cleanPhone, balance: { $gte: numAmount } },
        { $inc: { balance: -numAmount } },
        { new: true }
      ).lean();

      if (!updatedDoc) {
        return res.status(400).json({ ok: false, error: "በዋሌትዎ ውስጥ በቂ ቀሪ ሂሳብ የለም።" });
      }

      const finalBalance = Number(updatedDoc.balance) || 0;
      const cached = getOrCreateUser(cleanPhone, updatedDoc.name);
      cached.balance = finalBalance;
      saveStateToDisk();

      return res.json({
        ok: true,
        phone: cleanPhone,
        withdrawn: numAmount,
        balance: finalBalance
      });
    } catch (err) {
      console.error("MongoDB withdraw error:", err.message);
      return res.status(500).json({ ok: false, error: "የዳታቤዝ ስህተት አጋጥሟል።" });
    }
  }

  const user = getOrCreateUser(cleanPhone);
  if (user.balance < numAmount) {
    return res.status(400).json({ ok: false, error: "በዋሌትዎ ውስጥ በቂ ቀሪ ሂሳብ የለም።" });
  }

  user.balance = Number((user.balance - numAmount).toFixed(2));
  saveStateToDisk();

  return res.json({
    ok: true,
    phone: cleanPhone,
    withdrawn: numAmount,
    balance: user.balance
  });
});

io.on("connection", async (socket) => {
  const phone = String(socket.handshake.query.phone || "").trim().replace(/\s+/g, "");
  const name = String(socket.handshake.query.name || "Player").trim();
  if (phone && isValidPhone(phone)) {
    const user = await fetchFreshUser(phone, name);
    socketToPlayer.set(socket.id, { phone, round: roundState.round });

    const myTickets = [];
    for (const [tId, info] of roundState.roundPlayers.entries()) {
      if (info.phone === phone) {
        info.socketId = socket.id;
        myTickets.push(tId);
      }
    }

    socket.emit("midGameSync", {
      round: roundState.round,
      phase: roundState.phase,
      paused: roundState.paused,
      drawMode: roundState.drawMode,
      drawnNumbers: roundState.drawnNumbers,
      prizePool: getPrizePool(),
      takenTickets: Array.from(roundState.takenTickets),
      myTickets,
      balance: user.balance
    });
  }

  broadcastLobbyUpdate();

  socket.on("reserveCard", async ({ round, ticketId, phone: pPhone, name: pName }) => {
    if (roundState.phase !== "LOBBY" || Number(round) !== roundState.round) return;
    const id = Number(ticketId);
    const ownerPhone = String(pPhone || phone || "").trim().replace(/\s+/g, "");

    if (id < 1 || id > 400 || roundState.reservedCards.has(id)) {
      socket.emit("errorMsg", { error: `ካርቴላ #${id} ተይዟል።` });
      return;
    }
    if (!isValidPhone(ownerPhone)) {
      socket.emit("errorMsg", { error: "እባክዎ መጀመሪያ ስልክ ቁጥርዎን ያስገቡ።" });
      return;
    }

    const user = await fetchFreshUser(ownerPhone, pName || name);
    const currentReserved = getReservedCountForPhone(ownerPhone);
    if (currentReserved >= MAX_CARDS_PER_PLAYER) {
      socket.emit("errorMsg", { error: `እስከ ${MAX_CARDS_PER_PLAYER} ካርቴላ ብቻ መምረጥ ይችላሉ።` });
      return;
    }

    const neededBalance = (currentReserved + 1) * roundState.stake;
    if (user.balance < neededBalance) {
      socket.emit("errorMsg", { error: `ለ ${currentReserved + 1} ካርቴላ (${neededBalance.toFixed(2)} ETB) በቂ ባላንስ የለዎትም።` });
      return;
    }

    roundState.reservedCards.set(id, {
      phone: ownerPhone,
      name: user.name,
      socketId: socket.id
    });
    socketToPlayer.set(socket.id, { phone: ownerPhone, round: roundState.round });
    broadcastLobbyUpdate();
  });

  socket.on("releaseCard", ({ round, ticketId }) => {
    if (roundState.phase !== "LOBBY" || Number(round) !== roundState.round) return;
    const id = Number(ticketId);
    const entry = roundState.reservedCards.get(id);
    if (entry && entry.socketId === socket.id) {
      roundState.reservedCards.delete(id);
      broadcastLobbyUpdate();
    }
  });

  socket.on("joinRound", async (payload) => {
    if (!payload || !payload.phone) return;
    await fetchFreshUser(payload.phone, payload.name);
  });

  socket.on("ownerControl", async ({ ownerToken, action, drawMode }) => {
    if (String(ownerToken || "") !== OWNER_SECRET) {
      socket.emit("errorMsg", { error: "ያልተፈቀደ የOwner ትእዛዝ!" });
      return;
    }

    if (action === "START_GAME") {
      await beginGameRound();
    } else if (action === "PAUSE") {
      roundState.paused = true;
      clearInterval(roundState.drawTimer);
      clearTimeout(roundState.startDelayTimer);
      io.emit("ownerStateSync", { paused: true });
    } else if (action === "RESUME") {
      roundState.paused = false;
      io.emit("ownerStateSync", { paused: false });
      if (roundState.drawMode === "AUTO" && roundState.phase === "PLAYING" && !roundState.isSettlingWinner) {
        startDrawingLoop();
      }
    } else if (action === "SET_MODE" && (drawMode === "AUTO" || drawMode === "MANUAL")) {
      roundState.drawMode = drawMode;
      if (drawMode === "AUTO" && roundState.phase === "PLAYING" && !roundState.paused && !roundState.isSettlingWinner) {
        startDrawingLoop();
      } else {
        clearInterval(roundState.drawTimer);
      }
      broadcastLobbyUpdate();
    } else if (action === "DRAW_BALL") {
      if (roundState.drawMode === "MANUAL" && roundState.phase === "PLAYING" && !roundState.paused && !roundState.isSettlingWinner) {
        drawSingleBall();
      }
    } else if (action === "STOP_ROUND") {
      io.emit("ownerStateSync", { endRound: true });
      resetToNextLobby();
    }
  });

  socket.on("claimBingo", async ({ round, name: claimName, ticketId }) => {
    if (roundState.phase !== "PLAYING" || Number(round) !== roundState.round) return;
    if (roundState.isSettlingWinner) return;

    const id = Number(ticketId);
    const playerInfo = roundState.roundPlayers.get(id);

    if (!playerInfo) {
      socket.emit("errorMsg", { error: "ይህ ካርቴላ በዚህ ዙር አልተመዘገበም።" });
      return;
    }

    const drawnSet = new Set(roundState.drawnNumbers);
    if (!isWinningCard(id, drawnSet)) {
      socket.emit("errorMsg", { error: "ቢንጎ ገና አልተሟላም (Server verification failed)!" });
      return;
    }

    roundState.isSettlingWinner = true;
    roundState.phase = "ENDED";
    roundState.paused = false;
    clearRoundTimers();

    const totalPool = getPrizePool();
    const winners = [
      {
        ticketId: id,
        phone: playerInfo.phone,
        playerName: playerInfo.name || claimName || "Winner"
      }
    ];

    for (const [otherId, info] of roundState.roundPlayers.entries()) {
      if (otherId !== id && isWinningCard(otherId, drawnSet)) {
        winners.push({
          ticketId: otherId,
          phone: info.phone,
          playerName: info.name
        });
      }
    }

    const sharePrize = Number((totalPool / winners.length).toFixed(2));
    for (const w of winners) {
      const winnerUser = await fetchFreshUser(w.phone, w.playerName);
      winnerUser.balance = Number((winnerUser.balance + sharePrize).toFixed(2));
      winnerUser.gamesWon += 1;
      winnerUser.totalWon = Number((winnerUser.totalWon + sharePrize).toFixed(2));
      await persistUserRecord(winnerUser);
    }

    saveStateToDisk();

    const primaryWinner = winners[0];
    io.emit("bingoWinner", {
      round: roundState.round,
      ticketId: primaryWinner.ticketId,
      playerName:
        winners.length > 1
          ? winners.map((w) => `${w.playerName} (#${w.ticketId})`).join(", ")
          : primaryWinner.playerName,
      prize: sharePrize,
      winnersCount: winners.length
    });

    roundState.nextRoundTimer = setTimeout(() => {
      resetToNextLobby();
    }, 5500);
  });

  socket.on("disconnect", () => {
    socketToPlayer.delete(socket.id);
    if (roundState.phase === "LOBBY") {
      let changed = false;
      for (const [tId, info] of roundState.reservedCards.entries()) {
        if (info.socketId === socket.id) {
          roundState.reservedCards.delete(tId);
          changed = true;
        }
      }
      if (changed) broadcastLobbyUpdate();
    }
  });
});

connectMongoDB().finally(() => {
  startLobbyCountdown();
  server.listen(PORT, "0.0.0.0", () => {
    console.log(`Ethio Bingo server running on port ${PORT}`);
  });
});
