'use strict';

const path = require('path');
const fs = require('fs');
const crypto = require('crypto');
const express = require('express');

const PORT = Number(process.env.PORT) || 3000;
const DATA_DIR = path.join(__dirname, 'data');
const DATA_FILE = path.join(DATA_DIR, 'ranking.json');
const TOP_N = 20;

const MATCH_SECONDS = 60;
const MIN_SPAWN_GAP = 0.9;
const CRIT_MULT = 2;
const TIGER_MULT = 1.15;
const MAX_BASE = 150;
const MAX_CATCHES = Math.ceil(MATCH_SECONDS / MIN_SPAWN_GAP);
const MAX_PER_CATCH = Math.floor(MAX_BASE * CRIT_MULT * TIGER_MULT);
const MAX_SCORE = MAX_CATCHES * MAX_PER_CATCH;
const MIN_ELAPSED_MS = (MATCH_SECONDS - 2) * 1000;
const MAX_ELAPSED_MS = (MATCH_SECONDS + 60) * 1000;
const TICKET_TTL_MS = 10 * 60 * 1000;

const FISHERMEN = new Set(['Pedro', 'Tiago', 'João', 'André']);
const USERNAME_RE = /^[\p{L}\p{N} _-]{1,16}$/u;

// ---- Ranking guardado em arquivo JSON (sem compilação) ----
fs.mkdirSync(DATA_DIR, { recursive: true });
let scores = [];
try {
  scores = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
} catch (e) {
  scores = [];
}

function saveScores() {
  fs.writeFileSync(DATA_FILE, JSON.stringify(scores));
}

function getTop() {
  return [...scores]
    .sort((a, b) => b.score - a.score || a.created_at.localeCompare(b.created_at))
    .slice(0, TOP_N)
    .map(({ username, fisherman, score, created_at }) => ({ username, fisherman, score, created_at }));
}

// ---- Tickets de partida ----
const tickets = new Map();
function newTicket() {
  const id = crypto.randomBytes(24).toString('hex');
  tickets.set(id, { createdAt: Date.now(), used: false });
  return id;
}

// ---- Limite de requisições por IP ----
const hits = new Map();
function rateLimited(ip, max = 30, windowMs = 60 * 1000) {
  const now = Date.now();
  const recent = (hits.get(ip) || []).filter((t) => now - t < windowMs);
  recent.push(now);
  hits.set(ip, recent);
  return recent.length > max;
}

setInterval(() => {
  const now = Date.now();
  for (const [id, t] of tickets) if (now - t.createdAt > TICKET_TTL_MS) tickets.delete(id);
  for (const [ip, arr] of hits) if (arr.every((t) => now - t > 60 * 1000)) hits.delete(ip);
}, 60 * 1000).unref();

// ---- Ranking ao vivo (SSE) ----
const streamClients = new Set();
function broadcastRanking() {
  const payload = `data: ${JSON.stringify(getTop())}\n\n`;
  for (const res of streamClients) res.write(payload);
}

// ---- App ----
const app = express();
app.disable('x-powered-by');
app.set('trust proxy', 1);
app.use(express.json({ limit: '2kb' }));
app.use(express.static(path.join(__dirname, 'public'), { maxAge: '1h' }));

app.post('/api/match/start', (req, res) => {
  if (rateLimited(req.ip)) return res.status(429).json({ error: 'Muitas tentativas. Aguarde um pouco.' });
  res.json({ ticket: newTicket(), seconds: MATCH_SECONDS });
});

app.post('/api/match/finish', (req, res) => {
  const { ticket, username, fisherman, score, catches } = req.body || {};
  const fail = (msg) => res.status(400).json({ error: msg });

  if (typeof ticket !== 'string' || !tickets.has(ticket)) return fail('Partida não encontrada. Comece uma nova.');
  const t = tickets.get(ticket);
  if (t.used) return fail('Esta partida já foi enviada.');
  t.used = true;

  const elapsed = Date.now() - t.createdAt;
  if (elapsed < MIN_ELAPSED_MS || elapsed > MAX_ELAPSED_MS) return fail('Tempo de partida inválido.');

  const name = typeof username === 'string' ? username.trim().replace(/\s+/g, ' ') : '';
  if (!USERNAME_RE.test(name)) return fail('Nome inválido.');
  if (!FISHERMEN.has(fisherman)) return fail('Pescador inválido.');
  if (!Number.isInteger(score) || score < 0 || score > MAX_SCORE) return fail('Pontuação inválida.');
  if (!Number.isInteger(catches) || catches < 0 || catches > MAX_CATCHES) return fail('Quantidade de peixes inválida.');
  if (score > catches * MAX_PER_CATCH) return fail('Pontuação inválida.');

  scores.push({ username: name, fisherman, score, catches, created_at: new Date().toISOString() });
  saveScores();
  broadcastRanking();

  const position = scores.filter((s) => s.score > score).length + 1;
  res.json({ ok: true, position });
});

app.get('/api/ranking', (req, res) => res.json(getTop()));

app.get('/api/ranking/stream', (req, res) => {
  res.set({ 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive' });
  res.flushHeaders();
  res.write(`data: ${JSON.stringify(getTop())}\n\n`);
  streamClients.add(res);
  const heartbeat = setInterval(() => res.write(': ping\n\n'), 25 * 1000);
  req.on('close', () => { clearInterval(heartbeat); streamClients.delete(res); });
});

app.listen(PORT, () => console.log(`Pescaria Milagrosa rodando na porta ${PORT}`));
