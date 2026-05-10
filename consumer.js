require('dotenv').config();
const { Kafka } = require('kafkajs');
const { Pool } = require('pg');

// ── Connexion PostgreSQL ──────────────────────────────────────────────────────
const pool = new Pool({
  host: process.env.DB_HOST || 'localhost',
  port: parseInt(process.env.DB_PORT) || 5432,
  database: process.env.DB_NAME || 'kafka_tp9',
  user: process.env.DB_USER || 'postgres',
  password: process.env.DB_PASSWORD || '',
});

// ── Connexion Kafka ───────────────────────────────────────────────────────────
const kafka = new Kafka({
  clientId: 'tp9-consumer',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
});

const consumer = kafka.consumer({
  groupId: process.env.KAFKA_GROUP_ID || 'tp9-group',
});

const topic = process.env.KAFKA_TOPIC || 'test-topic';

// ── Insérer un message en base ────────────────────────────────────────────────
const saveMessage = async (topic, partition, offset, key, payload) => {
  const query = `
    INSERT INTO kafka_messages (topic, partition, "offset", key, payload)
    VALUES ($1, $2, $3, $4, $5)
    RETURNING id
  `;
  const values = [topic, partition, offset, key, payload];
  const result = await pool.query(query, values);
  return result.rows[0].id;
};

// ── Démarrage du consommateur ─────────────────────────────────────────────────
const run = async () => {
  // Tester la connexion DB
  await pool.query('SELECT NOW()');
  console.log(' Connecté à PostgreSQL');

  await consumer.connect();
  console.log(' Consommateur connecté à Kafka');

  await consumer.subscribe({ topic, fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const key = message.key ? message.key.toString() : null;
      const rawValue = message.value.toString();
      const offset = message.offset;

      let payload;
      try {
        payload = JSON.parse(rawValue);
      } catch (e) {
        console.error(' Erreur parsing JSON:', rawValue);
        return;
      }

      // Sauvegarder en base de données
      const id = await saveMessage(
        topic,
        partition,
        offset,
        key,
        JSON.stringify(payload)
      );

      console.log(
        ` [ID: ${id}] Partition=${partition} Offset=${offset}`,
        `| Capteur: ${payload.deviceId}`,
        `| Temp: ${payload.temperature}°C`,
        `| Status: ${payload.status}`
      );
    },
  });
};

// ── Gestion propre de l'arrêt ─────────────────────────────────────────────────
process.on('SIGINT', async () => {
  console.log('\n Arrêt du consommateur...');
  await consumer.disconnect();
  await pool.end();
  process.exit(0);
});

run().catch(console.error);