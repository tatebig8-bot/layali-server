
const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');

const app = express();
app.use(cors());
app.use(express.json({ limit: '20kb' }));

const server = http.createServer(app);

const io = new Server(server, {
  cors: {
    origin: process.env.CLIENT_URL || '*',
    methods: ['GET', 'POST']
  },
  pingInterval: 25000,
  pingTimeout: 20000
});

let queue = [];
const partners = new Map();
const profiles = new Map();
const requestTimes = new Map();

let online = 0;

function cleanProfile(profile = {}) {
  return {
    interests: Array.isArray(profile.interests)
      ? profile.interests
          .filter(x => typeof x === 'string')
          .slice(0, 20)
          .map(x => x.slice(0, 40))
      : [],
    country: typeof profile.country === 'string'
      ? profile.country.slice(0, 60)
      : '',
    mode: typeof profile.mode === 'string'
      ? profile.mode.slice(0, 20)
      : 'video'
  };
}

function allowedRequest(socket) {
  const now = Date.now();
  const previous = requestTimes.get(socket.id) || [];

  const recent = previous.filter(t => now - t < 10000);

  if (recent.length >= 30) return false;

  recent.push(now);
  requestTimes.set(socket.id, recent);

  return true;
}

function removeFromQueue(id) {
  queue = queue.filter(user => user.id !== id);
}

function interestsOverlap(a, b) {
  if (!a.length || !b.length) return 0;

  return a.filter(x => b.includes(x)).length;
}

function findMatch(me) {
  let best = null;
  let bestScore = -1;

  for (const user of queue) {
    if (user.id === me.id) continue;
    if (user.mode !== me.mode) continue;

    const score =
      interestsOverlap(me.interests, user.interests) * 10;

    if (score > bestScore) {
      bestScore = score;
      best = user;
    }
  }

  return best;
}

function cleanupPair(id) {
  const peerId = partners.get(id);

  if (!peerId) return;

  partners.delete(id);
  partners.delete(peerId);

  io.to(peerId).emit('partner-left');
}

function leave(id) {
  removeFromQueue(id);
  cleanupPair(id);
}

io.on('connection', socket => {
  online++;
  io.emit('online', online);

  socket.on('join-queue', (profile = {}) => {
    if (!allowedRequest(socket)) {
      socket.emit('error-message', 'Too many requests');
      return;
    }

    leave(socket.id);

    const me = {
      id: socket.id,
      ...cleanProfile(profile)
    };

    profiles.set(socket.id, me);

    const match = findMatch(me);

    if (match) {
      removeFromQueue(match.id);

      const roomId =
        'layali_' + Math.random().toString(36).slice(2, 12);

      partners.set(socket.id, match.id);
      partners.set(match.id, socket.id);

      io.to(match.id).emit('matched', {
        roomId,
        peerId: socket.id,
        partner: {
          country: me.country,
          interests: me.interests
        }
      });

      socket.emit('matched', {
        roomId,
        peerId: match.id,
        partner: {
          country: match.country,
          interests: match.interests
        }
      });

    } else {
      queue.push(me);

      socket.emit('waiting', {
        position: queue.length
      });
    }
  });

  socket.on('leave-queue', () => {
    leave(socket.id);
  });

  // WebRTC signaling: only the matched partner can receive signals.
  socket.on('signal', ({ to, data } = {}) => {
    if (!allowedRequest(socket)) return;

    if (!to || partners.get(socket.id) !== to) {
      return;
    }

    if (!data || typeof data !== 'object') return;

    const type = data.type;

    if (!['offer', 'answer', 'candidate'].includes(type)) {
      return;
    }

    io.to(to).emit('signal', {
      from: socket.id,
      data
    });
  });

  socket.on('report', ({ reportedId, reason } = {}) => {
    if (!reportedId || typeof reason !== 'string') return;

    if (partners.get(socket.id) !== reportedId) return;

    console.log('[REPORT]', {
      reporter: socket.id,
      reported: reportedId,
      reason: reason.slice(0, 500),
      date: new Date().toISOString()
    });

    socket.emit('report-received');
  });

  socket.on('disconnect', () => {
    leave(socket.id);

    profiles.delete(socket.id);
    requestTimes.delete(socket.id);

    online = Math.max(0, online - 1);

    io.emit('online', online);
  });
});

app.get('/health', (req, res) => {
  res.json({
    ok: true,
    service: 'Layali',
    online,
    waiting: queue.length
  });
});

app.get('/', (req, res) => {
  res.send('Layali server running');
});

const PORT = process.env.PORT || 3001;

server.listen(PORT, '0.0.0.0', () => {
  console.log('Layali server running on port', PORT);
});
