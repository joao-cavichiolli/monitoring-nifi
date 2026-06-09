import express from 'express';
import axios from 'axios';
import cors from 'cors';
import path from 'path';
import https from 'https';
import fs from 'fs/promises';
import { fileURLToPath } from 'url';

const app = express();
const port = process.env.PORT || 3000;

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

function parseCount(value) {
  if (typeof value === 'number') return value;
  if (!value) return 0;
  const n = parseInt(String(value).replace(/[^\d]/g, ''), 10);
  return Number.isNaN(n) ? 0 : n;
}

function normalizeUrl(baseUrl) {
  return String(baseUrl || '').trim().replace(/\/+$/, '');
}

async function resolveAuthHeaders(baseUrl, username, password, bearerToken, httpsAgent) {
  if (bearerToken) {
    return { Authorization: `Bearer ${bearerToken}` };
  }
  if (!username) return {};

  try {
    const body = new URLSearchParams({
      username,
      password: password || ''
    });
    const tokenResp = await axios.post(`${baseUrl}/access/token`, body.toString(), {
      timeout: 20000,
      httpsAgent,
      headers: { 'Content-Type': 'application/x-www-form-urlencoded', Accept: 'text/plain' }
    });
    const token = String(tokenResp.data || '').trim();
    if (token) return { Authorization: `Bearer ${token}` };
  } catch (_e) {
    // Fallback para Basic Auth abaixo
  }

  const basic = Buffer.from(`${username}:${password || ''}`).toString('base64');
  return { Authorization: `Basic ${basic}` };
}

async function nifiGet(baseUrl, endpoint, httpsAgent, authHeaders) {
  return axios.get(`${baseUrl}${endpoint}`, {
    timeout: 20000,
    headers: { Accept: 'application/json', ...authHeaders },
    httpsAgent
  });
}

async function fetchProcessGroupFlow(baseUrl, pgId, httpsAgent, authHeaders) {
  const resp = await nifiGet(baseUrl, `/flow/process-groups/${pgId}`, httpsAgent, authHeaders);
  const flow = resp.data?.processGroupFlow?.flow || {};
  const breadcrumb = resp.data?.processGroupFlow?.breadcrumb || {};
  const pgName = breadcrumb?.breadcrumb?.name || flow?.id || pgId;
  return { flow, pgName, pgId };
}

async function collectGroupFlows(baseUrl, rootPgId, httpsAgent, authHeaders) {
  const queue = [rootPgId];
  const seen = new Set();
  const out = [];
  while (queue.length > 0) {
    const currentId = queue.shift();
    if (!currentId || seen.has(currentId)) continue;
    seen.add(currentId);
    const item = await fetchProcessGroupFlow(baseUrl, currentId, httpsAgent, authHeaders);
    out.push(item);
    const childIds = (item.flow.processGroups || []).map((g) => g.id).filter(Boolean);
    childIds.forEach((id) => {
      if (!seen.has(id)) queue.push(id);
    });
  }
  return out;
}

async function readLastLogLines(logPath, maxLines = 120) {
  if (!logPath) return [];
  const text = await fs.readFile(logPath, 'utf8');
  return text.split(/\r?\n/).filter(Boolean).slice(-maxLines);
}

app.get('/api/monitor', async (req, res) => {
  const baseUrl = normalizeUrl(req.query.baseUrl);
  const pgId = req.query.pgId || 'root';
  const username = String(req.query.username || '').trim();
  const password = String(req.query.password || '');
  const bearerToken = String(req.query.bearerToken || '').trim();

  if (!baseUrl) {
    return res.status(400).json({ error: 'Parâmetro baseUrl é obrigatório.' });
  }

  try {
    const insecureTls = String(process.env.NIFI_TLS_INSECURE || '').toLowerCase() === 'true';
    const httpsAgent = new https.Agent({ rejectUnauthorized: !insecureTls });
    const authHeaders = await resolveAuthHeaders(baseUrl, username, password, bearerToken, httpsAgent);

    const [groupFlows, bulletinResp] = await Promise.all([
      collectGroupFlows(baseUrl, pgId, httpsAgent, authHeaders),
      nifiGet(baseUrl, '/flow/bulletin-board?limit=100', httpsAgent, authHeaders)
    ]);

    const processGroups = groupFlows.map((g) => ({ id: g.pgId, name: g.pgName }));
    const connections = groupFlows.flatMap((g) => (g.flow.connections || []).map((c) => {
      const status = c.status?.aggregateSnapshot || {};
      return {
        id: c.id,
        processGroupId: g.pgId,
        processGroupName: g.pgName,
        name: c.component?.name || (c.component?.selectedRelationships || []).join(', ') || '(sem nome)',
        source: c.component?.source?.name || c.sourceId || '?',
        destination: c.component?.destination?.name || c.destinationId || '?',
        queuedCount: parseCount(status.flowFilesQueued),
        queuedSize: parseCount(status.bytesQueued),
        backPressureObjectThreshold: parseCount(c.component?.backPressureObjectThreshold) || 10000
      };
    }));

    const processors = groupFlows.flatMap((g) => (g.flow.processors || []).map((p) => ({
      id: p.id,
      processGroupId: g.pgId,
      processGroupName: g.pgName,
      name: p.component?.name || '(sem nome)',
      type: p.component?.type || '',
      state: p.component?.state || 'UNKNOWN',
      runStatus: p.status?.aggregateSnapshot?.runStatus || 'UNKNOWN',
      tasks: parseCount(p.status?.aggregateSnapshot?.tasks),
      tasksDurationNanos: parseCount(p.status?.aggregateSnapshot?.tasksDurationNanos),
      bytesRead: parseCount(p.status?.aggregateSnapshot?.bytesRead),
      bytesWritten: parseCount(p.status?.aggregateSnapshot?.bytesWritten),
      flowFilesIn: parseCount(p.status?.aggregateSnapshot?.flowFilesIn),
      flowFilesOut: parseCount(p.status?.aggregateSnapshot?.flowFilesOut)
    })));

    const processorGroupById = new Map();
    processors.forEach((p) => {
      processorGroupById.set(p.id, p.processGroupName || '-');
    });
    const bulletins = (bulletinResp.data?.bulletinBoard?.bulletins || []).map((b) => {
      const bulletin = b.bulletin || {};
      const sourceId = bulletin.sourceId || bulletin.groupId || '';
      return {
        id: b.id,
        timestamp: bulletin.timestamp || '',
        sourceComponent: bulletin.sourceComponent || 'Sistema',
        sourceId,
        processGroupName: processorGroupById.get(sourceId) || '-',
        message: bulletin.message || '',
        severity: bulletin.level || 'INFO'
      };
    });

    const logPath = String(req.query.logPath || process.env.NIFI_LOG_PATH || '').trim();
    let appLogLines = [];
    if (logPath) {
      try {
        appLogLines = await readLastLogLines(logPath, 150);
      } catch (_e) {
        appLogLines = [];
      }
    }

    res.json({ connected: true, pgId, processGroups, connections, processors, bulletins, appLogLines, fetchedAt: new Date().toISOString() });
  } catch (error) {
    res.status(502).json({
      connected: false,
      error: error?.message || 'Falha ao consultar NiFi',
      details: error?.response?.data || null
    });
  }
});

app.get('/api/nifi-log', async (req, res) => {
  const logPath = String(req.query.logPath || process.env.NIFI_LOG_PATH || '').trim();
  const lines = parseCount(req.query.lines) || 120;
  if (!logPath) return res.status(400).json({ error: 'Informe logPath ou NIFI_LOG_PATH.' });
  try {
    const appLogLines = await readLastLogLines(logPath, Math.min(lines, 1000));
    res.json({ logPath, count: appLogLines.length, appLogLines });
  } catch (error) {
    res.status(500).json({ error: error?.message || 'Falha ao ler log.' });
  }
});

app.get('/api/health', (_req, res) => {
  res.json({ status: 'ok', at: new Date().toISOString() });
});

app.get('*', (_req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

app.listen(port, () => {
  console.log(`NiFi Monitor rodando em http://localhost:${port}`);
});
