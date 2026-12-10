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
