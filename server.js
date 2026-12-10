const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*' }
});

app.use(express.static(path.join(__dirname, 'public')));

let waitingUser = null;
const activePairs = new Map();

function broadcastOnlineCount() {
  io.emit('online_count', io.engine.clientsCount);
}

function unpair(socketId, notifyPartner = true) {
  if (waitingUser === socketId) {
    waitingUser = null;
  }

  const partnerId = activePairs.get(socketId);
  if (partnerId) {
    activePairs.delete(socketId);
    activePairs.delete(partnerId);

    if (notifyPartner) {
      io.to(partnerId).emit('stranger_disconnected');
    }
  }
}

io.on('connection', (socket) => {
  broadcastOnlineCount();

  socket.on('find_stranger', () => {
    unpair(socket.id, true);

    if (waitingUser && waitingUser !== socket.id) {
      const partnerId = waitingUser;
      waitingUser = null;

      activePairs.set(socket.id, partnerId);
      activePairs.set(partnerId, socket.id);

      socket.emit('matched');
      io.to(partnerId).emit('matched');
    } else {
      waitingUser = socket.id;
      socket.emit('searching');
    }
  });

  socket.on('send_message', (text) => {
    const partnerId = activePairs.get(socket.id);
    if (!partnerId || typeof text !== 'string') return;

    const clean = text.trim().slice(0, 1000);
    if (clean.length > 0) {
      io.to(partnerId).emit('receive_message', clean);
    }
  });

  socket.on('typing', (isTyping) => {
    const partnerId = activePairs.get(socket.id);
    if (partnerId) {
      io.to(partnerId).emit('stranger_typing', Boolean(isTyping));
    }
  });

  socket.on('leave_chat', () => {
    unpair(socket.id, true);
  });

  socket.on('disconnect', () => {
    unpair(socket.id, true);
    broadcastOnlineCount();
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Server running on http://localhost:${PORT}`);
});
const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');

const app = express();
const server = http.createServer(app);
const io = new Server(server);

app.use(express.static(path.join(__dirname, 'public')));

const waitingQueue = [];
const activePairs = new Map();

function sanitizeNickname(name) {
  const clean = String(name || '')
    .replace(/[^\p{L}\p{N}_\- ]/gu, '')
    .trim()
    .slice(0, 20);
  return clean || 'Anonymous';
}

function sanitizeTags(rawTags) {
  if (!Array.isArray(rawTags)) return [];
  const unique = new Set();
  for (const t of rawTags) {
    const clean = String(t || '')
      .toLowerCase()
      .replace(/[^a-z0-9\- ]/g, '')
      .trim()
      .slice(0, 18);
    if (clean) unique.add(clean);
    if (unique.size >= 5) break;
  }
  return Array.from(unique);
}

function getSharedTags(tagsA, tagsB) {
  const setB = new Set(tagsB);
  return tagsA.filter((t) => setB.has(t));
}

function removeFromQueue(socketId) {
  const idx = waitingQueue.findIndex((item) => item.socket.id === socketId);
  if (idx !== -1) {
    clearTimeout(waitingQueue[idx].timer);
    waitingQueue.splice(idx, 1);
  }
}

function unpairUser(socket, notifyPartner = true) {
  removeFromQueue(socket.id);
  const session = activePairs.get(socket.id);
  if (session) {
    const { partnerSocket } = session;
    activePairs.delete(socket.id);
    if (partnerSocket) {
      activePairs.delete(partnerSocket.id);
      if (notifyPartner && partnerSocket.connected) {
        partnerSocket.emit('stranger_disconnected');
      }
    }
  }
}

function connectPair(entryA, entryB, sharedTags = []) {
  const { socket: sockA, nickname: nickA } = entryA;
  const { socket: sockB, nickname: nickB } = entryB;

  activePairs.set(sockA.id, { partnerSocket: sockB, partnerNickname: nickB, sharedTags });
  activePairs.set(sockB.id, { partnerSocket: sockA, partnerNickname: nickA, sharedTags });

  sockA.emit('matched', { strangerName: nickB, sharedTags });
  sockB.emit('matched', { strangerName: nickA, sharedTags });
}

function pairUsers(socket, rawNickname, rawTags) {
  const nickname = sanitizeNickname(rawNickname);
  const tags = sanitizeTags(rawTags);

  for (let i = waitingQueue.length - 1; i >= 0; i--) {
    if (waitingQueue[i].socket.id === socket.id || !waitingQueue[i].socket.connected) {
      clearTimeout(waitingQueue[i].timer);
      waitingQueue.splice(i, 1);
    }
  }

  if (tags.length > 0) {
    const matchIdx = waitingQueue.findIndex(
      (item) =>
        item.socket.id !== socket.id &&
        item.socket.connected &&
        getSharedTags(tags, item.tags).length > 0
    );
    if (matchIdx !== -1) {
      const [partnerEntry] = waitingQueue.splice(matchIdx, 1);
      clearTimeout(partnerEntry.timer);
      connectPair({ socket, nickname, tags }, partnerEntry, getSharedTags(tags, partnerEntry.tags));
      return;
    }
  }

  if (tags.length === 0 && waitingQueue.length > 0) {
    const partnerEntry = waitingQueue.shift();
    clearTimeout(partnerEntry.timer);
    connectPair({ socket, nickname, tags }, partnerEntry, []);
    return;
  }

  const newEntry = { socket, nickname, tags, timer: null };
  if (tags.length > 0) {
    newEntry.timer = setTimeout(() => {
      const currentIdx = waitingQueue.findIndex((x) => x.socket.id === socket.id);
      if (currentIdx === -1) return;
      const fallbackIdx = waitingQueue.findIndex((x, i) => i !== currentIdx && x.socket.connected);
      if (fallbackIdx !== -1) {
        const first = Math.max(currentIdx, fallbackIdx);
        const second = Math.min(currentIdx, fallbackIdx);
        const removedFirst = waitingQueue.splice(first, 1)[0];
        const removedSecond = waitingQueue.splice(second, 1)[0];
        clearTimeout(removedFirst.timer);
        clearTimeout(removedSecond.timer);
        const me = removedFirst.socket.id === socket.id ? removedFirst : removedSecond;
        const other = removedFirst.socket.id === socket.id ? removedSecond : removedFirst;
        connectPair(me, other, []);
      }
    }, 4000);
  }
