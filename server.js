const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: '*',
    methods: ['GET', 'POST']
  }
});

let queue = [];
let online = 0;
let pairs = new Map();

function interestsOverlap(a, b) {
  if (!a.length || !b.length) return 1;
  return a.filter(x => b.includes(x)).length;
}

function findMatch(me) {
  let best = null, bestScore = -1;
  for (let u of queue) {
    if (u.id === me.id) continue;
    if (u.mode !== me.mode) continue;
    let score = interestsOverlap(me.interests, u.interests) * 10;
    if (score > bestScore) {
      bestScore = score;
      best = u;
    }
  }
  return best;
}

// دالة مساعدة لتنظيف الغرفة وإبلاغ الطرف الآخر عند المغادرة أو التخطي
function cleanupPair(socketId) {
  const roomId = pairs.get(socketId);
  if (roomId) {
    for (let [sid, r] of pairs.entries()) {
      if (r === roomId) {
        if (sid !== socketId) {
          io.to(sid).emit('partner-left');
        }
        pairs.delete(sid); // حذف الطرفين من الذاكرة بالكامل
      }
    }
  }
}

io.on('connection', (socket) => {
  online++;
  io.emit('online', online);

  socket.on('join-queue', (profile = {}) => {
    cleanupPair(socket.id); // تنظيف أي محادثة سابقة قبل البحث عن شريك جديد
    queue = queue.filter(u => u.id !== socket.id);

    const me = {
      id: socket.id,
      ...profile,
      interests: Array.isArray(profile.interests) ? profile.interests : []
    };

    const match = findMatch(me);
    if (match) {
      queue = queue.filter(u => u.id !== match.id);
      const roomId = 'room_' + Math.random().toString(36).slice(2, 10);
      pairs.set(socket.id, roomId);
      pairs.set(match.id, roomId);

      io.to(match.id).emit('matched', {
        roomId,
        peerId: socket.id,
        partner: { interests: me.interests, country: me.country }
      });
      socket.emit('matched', {
        roomId,
        peerId: match.id,
        partner: { interests: match.interests, country: match.country }
      });
    } else {
      queue.push(me);
      socket.emit('waiting', { position: queue.length });
    }
  });

  socket.on('leave-queue', () => {
    queue = queue.filter(u => u.id !== socket.id);
    cleanupPair(socket.id);
  });

  socket.on('signal', ({ to, data }) => {
    if (to) {
      io.to(to).emit('signal', { from: socket.id, data });
    }
  });

  socket.on('report', ({ reportedId, reason }) => {
    console.log('[REPORT]', reportedId, reason);
  });

  socket.on('disconnect', () => {
    online = Math.max(0, online - 1);
    queue = queue.filter(u => u.id !== socket.id);
    cleanupPair(socket.id);
    io.emit('online', online);
  });
});

app.get('/health', (req, res) => res.json({ ok: true, online, queue: queue.length }));
app.get('/', (req, res) => res.send('Layali server running. online:' + online));

const PORT = process.env.PORT || 3001;
server.listen(PORT, () => console.log('Layali server on', PORT));
