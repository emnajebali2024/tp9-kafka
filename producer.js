require('dotenv').config();
const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'tp9-producer',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
});

const producer = kafka.producer();
const topic = process.env.KAFKA_TOPIC || 'test-topic';

const run = async () => {
  await producer.connect();
  console.log(' Producteur connecté à Kafka');

  let counter = 0;

  setInterval(async () => {
    counter++;
    const event = {
      deviceId: `sensor-0${(counter % 3) + 1}`,          // Simule 3 capteurs
      temperature: Number((20 + Math.random() * 10).toFixed(2)),
      humidity: Number((40 + Math.random() * 30).toFixed(2)),
      status: Math.random() > 0.2 ? 'normal' : 'alert',  // 20% d'alertes
      createdAt: new Date().toISOString(),
    };

    await producer.send({
      topic,
      messages: [
        {
          key: event.deviceId,
          value: JSON.stringify(event),
        },
      ],
    });

    console.log(` [${counter}] Message produit:`, event);
  }, 1000);
};

// Gestion propre de l'arrêt
process.on('SIGINT', async () => {
  console.log('\n Arrêt du producteur...');
  await producer.disconnect();
  process.exit(0);
});

run().catch(console.error);