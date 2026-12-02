'use strict';

const { EventEmitter } = require('node:events');

class EventBus extends EventEmitter {
  constructor() {
    super();
    this.setMaxListeners(200);
    this.clients = new Set();
  }

  addSseClient(req, res) {
    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache, no-transform');
    res.setHeader('Connection', 'keep-alive');
    res.setHeader('X-Accel-Buffering', 'no');
    res.flushHeaders?.();

    const client = { res, createdAt: Date.now() };
    this.clients.add(client);

    // Send initial ping
    this._sendToClient(client, 'connected', { ts: new Date().toISOString() });

    const keepAlive = setInterval(() => {
      try {
        res.write(': keepalive\n\n');
      } catch {
        clearInterval(keepAlive);
        this.clients.delete(client);
      }
    }, 20000);

    req.on('close', () => {
      clearInterval(keepAlive);
      this.clients.delete(client);
    });
  }

  broadcast(event, data) {
    for (const client of this.clients) {
      this._sendToClient(client, event, data);
    }
  }

  _sendToClient(client, event, data) {
    try {
      client.res.write(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
    } catch {
      this.clients.delete(client);
    }
  }

  closeAll() {
    for (const client of this.clients) {
      try {
        client.res.end();
      } catch {
        // ignore
      }
    }
    this.clients.clear();
  }
}

module.exports = { EventBus };
