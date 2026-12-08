
const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const cors = require("cors");
const crypto = require("crypto");

const app = express();
const server = http.createServer(app);

app.use(cors());
app.use(express.json({ limit: "20kb" }));

const allowedOrigins = process.env.CLIENT_URL
  ? process.env.CLIENT_URL.split(",").map((url) => url.trim())
  : "*";

const io = new Server(server, {
  cors: {
    origin: allowedOrigins,
    methods: ["GET", "POST"],
  },
});

const PORT = process.env.PORT || 3001;

// Waiting users and active partners
const queue = new Map();
const partners = new Map();
const rooms = new Map();
const blockedPairs = new Set();

// Basic rate limiting
const rateLimits = new Map();

function isRateLimited(socketId, eventName, limit = 30) {
  const key = `${socketId}:${eventName}`;
  const now = Date.now();
  const windowMs = 10_000;

  let record = rateLimits.get(key);

  if (!record || now - record.start > windowMs) {
    record = { start: now, count: 0 };
  }

  record.count += 1;
  rateLimits.set(key, record);

  return record.count > limit;
}

function cleanProfile(profile = {}) {
  return {
    country:
      typeof profile.country === "string"
        ? profile.country.slice(0, 60).trim()
        : "",
    interests: Array.isArray(profile.interests)
      ? profile.interests
          .filter((item) => typeof item === "string")
          .slice(0, 10)
          .map((item) => item.slice(0, 40).trim())
      : [],
    gender:
      typeof profile.gender === "string"
        ? profile.gender.slice(0, 20).trim()
        : "any",
  };
}

function getPairKey(a, b) {
  return [a, b].sort().join(":");
}

function interestsOverlap(a, b) {
  return a.some((interest) =>
    b.some(
      (other) =>
        interest.toLowerCase() === other.toLowerCase()
    )
  );
}

function findMatch(userId, profile) {
  let bestUser = null;
  let bestScore = -1;

  for (const [candidateId, candidateProfile] of queue.entries()) {
    if (candidateId === userId) continue;

    if (
      blockedPairs.has(getPairKey(userId, candidateId))
    ) {
      continue;
    }

    let score = 0;

    if (
      profile.country &&
      candidateProfile.country &&
      profile.country === candidateProfile.country
    ) {
      score += 1;
    }

    if (
      profile.interests.length &&
      candidateProfile.interests.length &&
      interestsOverlap(
        profile.interests,
        candidateProfile.interests
      )
    ) {
      score += 2;
    }

    if (score > bestScore) {
      bestScore = score;
      bestUser = candidateId;
    }
  }

  return bestUser;
}

function removeFromQueue(userId) {
  queue.delete(userId);
}

function endPair(userId, reason = "disconnected") {
  const partnerId = partners.get(userId);

  if (!partnerId) return;

  partners.delete(userId);
  partners.delete(partnerId);

  const roomId = rooms.get(userId);

  rooms.delete(userId);
  rooms.delete(partnerId);

  const partnerSocket = io.sockets.sockets.get(partnerId);

  if (partnerSocket) {
    partnerSocket.leave(roomId);
    partnerSocket.emit("partner-left", { reason });
  }
}

function leaveQueue(socket) {
  removeFromQueue(socket.id);
  endPair(socket.id, "left");
  socket.emit("queue-left");
}

io.on("connection", (socket) => {
  console.log("User connected:", socket.id);

  socket.emit("connected", {
    id: socket.id,
    service: "Layali",
  });

  socket.on("join-queue", (profile = {}) => {
    if (isRateLimited(socket.id, "join-queue", 10)) {
      socket.emit("error-message", {
        message: "Too many requests. Please wait.",
      });
      return;
    }

    leaveQueue(socket);

    const clean = cleanProfile(profile);

    const matchId = findMatch(socket.id, clean);

    if (matchId) {
      const matchProfile = queue.get(matchId);
      queue.delete(matchId);

      const roomId = crypto.randomUUID();

      partners.set(socket.id, matchId);
      partners.set(matchId, socket.id);

      rooms.set(socket.id, roomId);
      rooms.set(matchId, roomId);

      socket.join(roomId);

      const matchSocket = io.sockets.sockets.get(matchId);

      if (matchSocket) {
        matchSocket.join(roomId);

        socket.emit("matched", {
          roomId,
          partnerId: matchId,
          partner: matchProfile,
        });

        matchSocket.emit("matched", {
          roomId,
          partnerId: socket.id,
          partner: clean,
        });
      } else {
        partners.delete(socket.id);
        partners.delete(matchId);
        rooms.delete(socket.id);
        rooms.delete(matchId);
        queue.set(socket.id, clean);
        socket.emit("waiting");
      }
    } else {
      queue.set(socket.id, clean);
      socket.emit("waiting");
    }
  });

  socket.on("leave-queue", () => {
    leaveQueue(socket);
  });

  socket.on("signal", (data = {}) => {
    if (isRateLimited(socket.id, "signal", 100)) return;

    const partnerId = partners.get(socket.id);

    if (!partnerId || !data.signal) return;

    const partnerSocket = io.sockets.sockets.get(partnerId);

    if (partnerSocket) {
      partnerSocket.emit("signal", {
        from: socket.id,
        signal: data.signal,
      });
    }
  });

  socket.on("report", (data = {}) => {
    if (isRateLimited(socket.id, "report", 5)) return;

    const partnerId = partners.get(socket.id);

    console.log("Layali report:", {
      reporter: socket.id,
      reportedUser: partnerId || null,
      reason:
        typeof data.reason === "string"
          ? data.reason.slice(0, 300)
          : "unspecified",
      timestamp: new Date().toISOString(),
    });

    socket.emit("report-received");
  });

  socket.on("block", () => {
    const partnerId = partners.get(socket.id);

    if (!partnerId) return;

    blockedPairs.add(getPairKey(socket.id, partnerId));
    endPair(socket.id, "blocked");

    socket.emit("user-blocked");
  });

  socket.on("disconnect", () => {
    console.log("User disconnected:", socket.id);

    removeFromQueue(socket.id);
    endPair(socket.id, "disconnected");
    rateLimits.forEach((value, key) => {
      if (key.startsWith(`${socket.id}:`)) {
        rateLimits.delete(key);
      }
    });
  });
});

app.get("/", (req, res) => {
  res.json({
    service: "Layali",
    status: "online",
  });
});

app.get("/health", (req, res) => {
  res.json({
    ok: true,
    service: "Layali",
    online: io.engine.clientsCount,
    waiting: queue.size,
  });
});

server.listen(PORT, () => {
  console.log(`Layali server running on port ${PORT}`);
});
