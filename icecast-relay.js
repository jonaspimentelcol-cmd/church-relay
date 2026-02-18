#!/usr/bin/env node
/**
 * ============================================
 * ICECAST RELAY SERVER
 * ============================================
 *
 * Puente entre n8n y el servidor Icecast.
 * Recibe chunks de audio traducido desde n8n via HTTP POST,
 * los almacena en un buffer, y los envia a Icecast
 * para que los oyentes puedan escuchar el stream.
 *
 * VARIABLES DE ENTORNO:
 *   RELAY_PORT           - Puerto del relay (default: 3001)
 *   ICECAST_HOST         - Hostname de Icecast (default: icecast)
 *   ICECAST_PORT         - Puerto de Icecast (default: 8000)
 *   ICECAST_MOUNT        - Mountpoint (default: /traduccion)
 *   ICECAST_SOURCE_PASSWORD - Password de source (default: hackme)
 */

const http = require('http');
const express = require('express');
const net = require('net');

const app = express();

// ============ CONFIGURACION ============

const CONFIG = {
  port: parseInt(process.env.RELAY_PORT || '3001'),
  icecast: {
    // En EasyPanel, los servicios del mismo proyecto se comunican por nombre
    host: process.env.ICECAST_HOST || 'icecast',
    port: parseInt(process.env.ICECAST_PORT || '8000'),
    mountpoint: process.env.ICECAST_MOUNT || '/traduccion',
    sourcePassword: process.env.ICECAST_SOURCE_PASSWORD || 'hackme',
    streamName: 'Church Live Translation',
    streamDescription: 'Live Spanish to English sermon translation',
    streamGenre: 'Speech',
    contentType: 'audio/mpeg'
  },
  maxBufferSize: 50,
  silenceDuration: 500
};

// ============ ESTADO ============

let icecastSocket = null;
let isConnected = false;
let audioBuffer = [];
let totalChunksReceived = 0;
let totalChunksSent = 0;
let startTime = Date.now();

// ============ ICECAST CONNECTION ============

function connectToIcecast() {
  return new Promise((resolve, reject) => {
    console.log(`[RELAY] Conectando a Icecast: ${CONFIG.icecast.host}:${CONFIG.icecast.port}${CONFIG.icecast.mountpoint}`);

    icecastSocket = new net.Socket();

    icecastSocket.connect(CONFIG.icecast.port, CONFIG.icecast.host, () => {
      const authString = Buffer.from(`source:${CONFIG.icecast.sourcePassword}`).toString('base64');

      const headers = [
        `PUT ${CONFIG.icecast.mountpoint} HTTP/1.1`,
        `Host: ${CONFIG.icecast.host}`,
        `Authorization: Basic ${authString}`,
        `Content-Type: ${CONFIG.icecast.contentType}`,
        `Ice-Name: ${CONFIG.icecast.streamName}`,
        `Ice-Description: ${CONFIG.icecast.streamDescription}`,
        `Ice-Genre: ${CONFIG.icecast.streamGenre}`,
        `Ice-Public: 1`,
        `Ice-Audio-Info: channels=1;samplerate=24000;bitrate=64`,
        '',
        ''
      ].join('\r\n');

      icecastSocket.write(headers);
    });

    icecastSocket.once('data', (data) => {
      const response = data.toString();
      if (response.includes('200 OK') || response.includes('HTTP/1.0 200')) {
        console.log('[RELAY] Conectado a Icecast exitosamente!');
        console.log(`[RELAY] Stream: http://${CONFIG.icecast.host}:${CONFIG.icecast.port}${CONFIG.icecast.mountpoint}`);
        isConnected = true;
        resolve();
      } else {
        console.error('[RELAY] Icecast rechazo la conexion:', response.trim());
        reject(new Error('Icecast connection rejected: ' + response.trim()));
      }
    });

    icecastSocket.on('error', (error) => {
      console.error('[RELAY] Error de conexion Icecast:', error.message);
      isConnected = false;
      setTimeout(() => {
        console.log('[RELAY] Reintentando conexion a Icecast...');
        connectToIcecast().catch(() => {});
      }, 5000);
    });

    icecastSocket.on('close', () => {
      console.log('[RELAY] Conexion a Icecast cerrada');
      isConnected = false;
      setTimeout(() => {
        console.log('[RELAY] Reconectando a Icecast...');
        connectToIcecast().catch(() => {});
      }, 5000);
    });

    setTimeout(() => {
      if (!isConnected) {
        reject(new Error('Timeout conectando a Icecast'));
      }
    }, 10000);
  });
}

function sendToIcecast(buf) {
  if (!isConnected || !icecastSocket) {
    console.warn('[RELAY] No conectado a Icecast, chunk descartado');
    return false;
  }
  try {
    icecastSocket.write(buf);
    totalChunksSent++;
    return true;
  } catch (error) {
    console.error('[RELAY] Error enviando a Icecast:', error.message);
    return false;
  }
}

function generateSilenceFrame() {
  return Buffer.from([
    0xFF, 0xFB, 0x90, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x49, 0x6E, 0x66, 0x6F
  ]);
}

// ============ PROCESAMIENTO DE BUFFER ============

function processBufferLoop() {
  setInterval(() => {
    if (audioBuffer.length > 0) {
      const chunk = audioBuffer.shift();
      sendToIcecast(chunk);
    }
  }, 100);
}

// ============ API ENDPOINTS ============

app.use(express.json({ limit: '10mb' }));

/**
 * POST /push-audio
 * Recibe chunks de audio traducido desde n8n
 */
// Usar app.all para aceptar POST y GET (EasyPanel proxy puede convertir POST→GET en redirect)
app.all('/push-audio', (req, res) => {
  try {
    const { audioBase64, chunkIndex, sessionId, isSilence } = req.body;
    totalChunksReceived++;

    if (isSilence || !audioBase64) {
      const silenceBuffer = generateSilenceFrame();
      for (let i = 0; i < 20; i++) {
        audioBuffer.push(silenceBuffer);
      }
      console.log(`[RELAY] Chunk ${chunkIndex}: silencio`);
    } else {
      const audioData = Buffer.from(audioBase64, 'base64');
      audioBuffer.push(audioData);
      console.log(`[RELAY] Chunk ${chunkIndex}: ${(audioData.length / 1024).toFixed(1)} KB encolado`);
    }

    if (audioBuffer.length > CONFIG.maxBufferSize) {
      console.warn(`[RELAY] Buffer grande: ${audioBuffer.length} chunks. Descartando antiguos.`);
      audioBuffer = audioBuffer.slice(-CONFIG.maxBufferSize);
    }

    res.json({
      status: 'ok',
      bufferSize: audioBuffer.length,
      totalReceived: totalChunksReceived,
      totalSent: totalChunksSent,
      connected: isConnected
    });
  } catch (error) {
    console.error('[RELAY] Error procesando chunk:', error.message);
    res.status(500).json({ error: error.message });
  }
});

/**
 * GET /health
 */
app.get('/health', (req, res) => {
  const uptime = Math.floor((Date.now() - startTime) / 1000);
  res.json({
    status: isConnected ? 'healthy' : 'disconnected',
    icecast: {
      connected: isConnected,
      host: CONFIG.icecast.host,
      port: CONFIG.icecast.port,
      mountpoint: CONFIG.icecast.mountpoint
    },
    stats: {
      uptimeSeconds: uptime,
      chunksReceived: totalChunksReceived,
      chunksSent: totalChunksSent,
      bufferSize: audioBuffer.length
    }
  });
});

/**
 * GET /stats — Dashboard simple
 */
app.get('/stats', (req, res) => {
  const uptime = Math.floor((Date.now() - startTime) / 1000);
  const hours = Math.floor(uptime / 3600);
  const minutes = Math.floor((uptime % 3600) / 60);
  const seconds = uptime % 60;

  res.send(`<!DOCTYPE html>
<html lang="es">
<head>
  <meta charset="UTF-8">
  <title>Church Translator - Dashboard</title>
  <meta http-equiv="refresh" content="5">
  <style>
    * { margin: 0; padding: 0; box-sizing: border-box; }
    body { font-family: -apple-system, sans-serif; background: #1a1a2e; color: #eee; padding: 20px; }
    .container { max-width: 800px; margin: 0 auto; }
    h1 { text-align: center; margin-bottom: 30px; }
    .status { text-align: center; padding: 15px; border-radius: 12px; margin-bottom: 20px; font-size: 1.2em; }
    .status.healthy { background: #0d7a3e; }
    .status.disconnected { background: #c0392b; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 15px; }
    .card { background: #16213e; padding: 20px; border-radius: 12px; text-align: center; }
    .card .value { font-size: 2em; font-weight: bold; color: #e94560; }
    .card .label { font-size: 0.85em; color: #aaa; margin-top: 5px; }
    .stream-link { text-align: center; margin-top: 20px; }
    .stream-link a { color: #e94560; font-size: 1.1em; }
  </style>
</head>
<body>
  <div class="container">
    <h1>Church Live Translator</h1>
    <div class="status ${isConnected ? 'healthy' : 'disconnected'}">
      ${isConnected ? 'Stream Activo' : 'Desconectado de Icecast'}
    </div>
    <div class="grid">
      <div class="card"><div class="value">${hours}h ${minutes}m ${seconds}s</div><div class="label">Tiempo Activo</div></div>
      <div class="card"><div class="value">${totalChunksReceived}</div><div class="label">Chunks Recibidos</div></div>
      <div class="card"><div class="value">${totalChunksSent}</div><div class="label">Chunks Enviados</div></div>
      <div class="card"><div class="value">${audioBuffer.length}</div><div class="label">Buffer Actual</div></div>
    </div>
    <div class="stream-link">
      <p>Link para oyentes:</p>
      <a href="https://iceb-icecast.76peyy.easypanel.host/traduccion">
        https://iceb-icecast.76peyy.easypanel.host/traduccion
      </a>
    </div>
  </div>
</body>
</html>`);
});

/**
 * POST /emergency-stop
 */
app.post('/emergency-stop', (req, res) => {
  console.log('[RELAY] PAUSA DE EMERGENCIA activada');
  audioBuffer = [];
  if (icecastSocket) {
    icecastSocket.destroy();
    isConnected = false;
  }
  res.json({ status: 'stopped' });
});

// ============ INICIAR ============

async function main() {
  console.log('==================================================');
  console.log('  ICECAST RELAY SERVER');
  console.log('==================================================');
  console.log(`  Puerto relay: ${CONFIG.port}`);
  console.log(`  Icecast: ${CONFIG.icecast.host}:${CONFIG.icecast.port}${CONFIG.icecast.mountpoint}`);
  console.log(`  Source password: ${'*'.repeat(CONFIG.icecast.sourcePassword.length)}`);
  console.log('==================================================\n');

  app.listen(CONFIG.port, '0.0.0.0', () => {
    console.log(`[RELAY] Servidor corriendo en puerto ${CONFIG.port}`);
    console.log(`[RELAY] Dashboard: http://0.0.0.0:${CONFIG.port}/stats`);
    console.log(`[RELAY] Health: http://0.0.0.0:${CONFIG.port}/health\n`);
  });

  try {
    await connectToIcecast();
  } catch (error) {
    console.warn('[RELAY] No se pudo conectar a Icecast:', error.message);
    console.log('[RELAY] Reintentara automaticamente cada 5 segundos.\n');
  }

  processBufferLoop();
}

main().catch(console.error);
