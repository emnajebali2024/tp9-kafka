require('dotenv').config();
const express = require('express');
const { Pool } = require('pg');

const app = express();
app.use(express.json());

// ── Connexion PostgreSQL ──────────────────────────────────────────────────────
const pool = new Pool({
  host: process.env.DB_HOST || 'localhost',
  port: parseInt(process.env.DB_PORT) || 5432,
  database: process.env.DB_NAME || 'kafka_tp9',
  user: process.env.DB_USER || 'postgres',
  password: process.env.DB_PASSWORD || '',
});

// ── GET /messages — Tous les messages (avec filtres optionnels) ───────────────
app.get('/messages', async (req, res) => {
  try {
    const { topic, deviceId, status, limit = 50, page = 1 } = req.query;
    const offset = (page - 1) * limit;

    let query = `SELECT * FROM kafka_messages WHERE 1=1`;
    const params = [];
    let paramIdx = 1;

    if (topic) {
      query += ` AND topic = $${paramIdx++}`;
      params.push(topic);
    }
    if (deviceId) {
      query += ` AND payload->>'deviceId' = $${paramIdx++}`;
      params.push(deviceId);
    }
    if (status) {
      query += ` AND payload->>'status' = $${paramIdx++}`;
      params.push(status);
    }

    // Compter le total
    const countResult = await pool.query(
      `SELECT COUNT(*) FROM kafka_messages WHERE 1=1` +
        (topic ? ` AND topic = '${topic}'` : ''),
    );
    const total = parseInt(countResult.rows[0].count);

    query += ` ORDER BY received_at DESC LIMIT $${paramIdx++} OFFSET $${paramIdx++}`;
    params.push(parseInt(limit), offset);

    const result = await pool.query(query, params);

    res.json({
      success: true,
      total,
      page: parseInt(page),
      limit: parseInt(limit),
      data: result.rows,
    });
  } catch (err) {
    console.error('Erreur GET /messages:', err);
    res.status(500).json({ success: false, error: err.message });
  }
});

// ── GET /messages/:id — Un message par ID ────────────────────────────────────
app.get('/messages/:id', async (req, res) => {
  try {
    const { id } = req.params;

    if (isNaN(id)) {
      return res.status(400).json({ success: false, error: 'ID invalide' });
    }

    const result = await pool.query(
      'SELECT * FROM kafka_messages WHERE id = $1',
      [parseInt(id)]
    );

    if (result.rows.length === 0) {
      return res
        .status(404)
        .json({ success: false, error: `Message ID ${id} introuvable` });
    }

    res.json({ success: true, data: result.rows[0] });
  } catch (err) {
    console.error('Erreur GET /messages/:id:', err);
    res.status(500).json({ success: false, error: err.message });
  }
});

// ── GET /stats — Statistiques ─────────────────────────────────────────────────
app.get('/stats', async (req, res) => {
  try {
    const result = await pool.query(`
      SELECT
        COUNT(*) AS total_messages,
        COUNT(DISTINCT payload->>'deviceId') AS total_devices,
        AVG((payload->>'temperature')::float) AS avg_temperature,
        MAX((payload->>'temperature')::float) AS max_temperature,
        MIN((payload->>'temperature')::float) AS min_temperature,
        COUNT(*) FILTER (WHERE payload->>'status' = 'alert') AS total_alerts,
        MIN(received_at) AS first_message,
        MAX(received_at) AS last_message
      FROM kafka_messages
    `);

    res.json({ success: true, data: result.rows[0] });
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

// ── GET /messages/device/:deviceId — Messages par capteur ────────────────────
app.get('/messages/device/:deviceId', async (req, res) => {
  try {
    const { deviceId } = req.params;
    const result = await pool.query(
      `SELECT * FROM kafka_messages
       WHERE payload->>'deviceId' = $1
       ORDER BY received_at DESC LIMIT 20`,
      [deviceId]
    );
    res.json({ success: true, count: result.rows.length, data: result.rows });
  } catch (err) {
    res.status(500).json({ success: false, error: err.message });
  }
});

// ── Démarrage du serveur ──────────────────────────────────────────────────────
const PORT = process.env.PORT || 3000;
app.listen(PORT, () => {
  console.log(` API REST démarrée sur http://localhost:${PORT}`);
  console.log(`   GET http://localhost:${PORT}/messages`);
  console.log(`   GET http://localhost:${PORT}/messages/:id`);
  console.log(`   GET http://localhost:${PORT}/messages/device/:deviceId`);
  console.log(`   GET http://localhost:${PORT}/stats`);
});