'use strict';

// Xóa các queue, exchange thử nghiệm và thư mục data cục bộ
const fs = require('fs');
const amqp = require('amqplib');
const { RABBITMQ_URL, EXCHANGE_NAME, QUEUES, DATA_DIR } = require('../src/config');

async function reset() {
  const connection = await amqp.connect(RABBITMQ_URL);
  const channel = await connection.createChannel();

  const queueNames = Object.values(QUEUES);
  for (const queueName of queueNames) {
    try {
      await channel.deleteQueue(queueName);
      console.log(`[Reset] Đã xóa queue: ${queueName}`);
    } catch (err) {
      console.log(`[Reset] Không xóa được queue ${queueName}: ${err.message}`);
    }
  }

  try {
    await channel.deleteExchange(EXCHANGE_NAME);
    console.log(`[Reset] Đã xóa exchange: ${EXCHANGE_NAME}`);
  } catch (err) {
    console.log(`[Reset] Không xóa được exchange ${EXCHANGE_NAME}: ${err.message}`);
  }

  await channel.close();
  await connection.close();

  if (fs.existsSync(DATA_DIR)) {
    fs.rmSync(DATA_DIR, { recursive: true, force: true });
    console.log(`[Reset] Đã xóa thư mục data cục bộ`);
  }

  console.log('[Reset] Xong.');
}

reset().catch((err) => {
  console.error('[Reset] Lỗi:', err.message);
  process.exit(1);
});
