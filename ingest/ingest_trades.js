const fs = require('fs');
const csv = require('csv-parser');
const { Kafka } = require('kafkajs');

const kafka = new Kafka({ brokers: ['redpanda:9092'] });
const producer = kafka.producer();

async function run() {
  await producer.connect();
  console.log('Producer connected');

  const stream = fs.createReadStream('../trades_data.csv').pipe(csv());

  stream.on('data', async (row) => {
    const normalized = {
      ...row,
      price_in_sol: parseFloat(row.price_in_sol || 0),
      amount_in_sol: parseFloat(row.amount_in_sol || 0),
      amount_in_token: parseFloat(row.amount_in_token || 0),
      ingested_at: row.ingested_at || new Date().toISOString()
    };
    try {
      await producer.send({
        topic: 'trade-data',
        messages: [{ value: JSON.stringify(normalized) }]
      });
    } catch (err) {
      console.error('Send error', err);
    }
  });

  stream.on('end', async () => {
    console.log('CSV ingest finished');
    await producer.disconnect();
  });
}

run().catch(console.error);
