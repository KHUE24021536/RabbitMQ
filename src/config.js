'use strict';

const fs = require('fs');
const path = require('path');
const amqp = require('amqplib');

const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://guest:guest@localhost:5672';
const EXCHANGE_NAME = 'dang_ky_mon';
const QUEUES = {
  email: 'queue_email',
  hocPhi: 'queue_hoc_phi',
  thoiKhoaBieu: 'queue_thoi_khoa_bieu',
  thongKe: 'queue_thong_ke_si_so',
  shared: 'queue_chung',
};

const DON_GIA_TIN_CHI = 500_000;
const DATA_DIR = path.join(__dirname, '..', 'data');
const SENT_MESSAGES_FILE = path.join(DATA_DIR, 'sent_messages.json');

// Format số tiền sang dạng VNĐ
function formatVND(amount) {
  return `${new Intl.NumberFormat('vi-VN').format(amount)} VNĐ`;
}

// Tạo thư mục data nếu chưa có
function ensureDataDir() {
  fs.mkdirSync(DATA_DIR, { recursive: true });
}

// Đọc file JSON từ ổ đĩa, trả về giá trị mặc định nếu chưa tồn tại
function readJsonFile(filePath, defaultValue) {
  try {
    if (!fs.existsSync(filePath)) {
      return structuredClone(defaultValue);
    }
    const raw = fs.readFileSync(filePath, 'utf8');
    return JSON.parse(raw);
  } catch (err) {
    console.warn(`Không đọc được ${filePath}, dùng dữ liệu mặc định: ${err.message}`);
    return structuredClone(defaultValue);
  }
}

// Ghi dữ liệu JSON ra ổ đĩa
function writeJsonFile(filePath, data) {
  ensureDataDir();
  fs.writeFileSync(filePath, JSON.stringify(data, null, 2), 'utf8');
}

// Đọc các tham số dạng key value hoặc flag từ dòng lệnh
function parseCliArgs(argv) {
  const args = {};
  for (let i = 0; i < argv.length; i += 1) {
    const token = argv[i];
    if (!token.startsWith('--')) continue;
    const key = token.slice(2);
    const next = argv[i + 1];
    if (next && !next.startsWith('--')) {
      args[key] = next;
      i += 1;
    } else {
      args[key] = true;
    }
  }
  return args;
}

// Chọn tên và cấu hình queue theo chế độ chạy
function resolveQueueConfig({ defaultQueue, sharedQueue, ephemeral }) {
  if (ephemeral) {
    return {
      queueName: '',
      options: { exclusive: true, autoDelete: true },
    };
  }
  if (sharedQueue) {
    return {
      queueName: QUEUES.shared,
      options: { durable: true },
    };
  }
  return {
    queueName: defaultQueue,
    options: { durable: true },
  };
}

// Hàm dùng chung để chạy một subscriber (tạo queue, bind exchange, manual ack, chống trùng)
async function startSubscriber({
  serviceName,
  defaultQueue,
  sharedQueue = false,
  ephemeral = false,
  dedup = true,
  stateFileName = null,
  defaultState = {},
  onMessage,
  onDuplicate,
}) {
  const statePath = stateFileName ? path.join(DATA_DIR, stateFileName) : null;
  const baseDefault = { processedIds: [], ...defaultState };
  const state = statePath ? readJsonFile(statePath, baseDefault) : structuredClone(baseDefault);
  if (!Array.isArray(state.processedIds)) {
    state.processedIds = [];
  }
  const processedSet = new Set(state.processedIds);

  const connection = await amqp.connect(RABBITMQ_URL);
  const channel = await connection.createChannel();
  await channel.assertExchange(EXCHANGE_NAME, 'fanout', { durable: true });

  const qConfig = resolveQueueConfig({ defaultQueue, sharedQueue, ephemeral });
  const asserted = await channel.assertQueue(qConfig.queueName, qConfig.options);
  await channel.bindQueue(asserted.queue, EXCHANGE_NAME, '');
  await channel.prefetch(1);

  const notes = [];
  if (ephemeral) notes.push('queue tạm');
  else if (sharedQueue) notes.push('dùng chung queue');
  if (!dedup) notes.push('chưa bật chống trùng');
  const suffix = notes.length > 0 ? ` (${notes.join(', ')})` : '';
  console.log(`[${serviceName}] Đang lắng nghe queue "${asserted.queue}" (exchange: ${EXCHANGE_NAME})${suffix}...`);

  await channel.consume(
    asserted.queue,
    async (msg) => {
      if (!msg) return;
      let payload;
      try {
        payload = JSON.parse(msg.content.toString('utf8'));
      } catch (err) {
        console.error(`[${serviceName}] Lỗi đọc JSON, bỏ qua message:`, err.message);
        channel.nack(msg, false, false);
        return;
      }

      const msgId = payload.messageId || msg.properties.messageId || 'UNKNOWN';
      if (dedup && processedSet.has(msgId)) {
        if (typeof onDuplicate === 'function') {
          onDuplicate(payload, state);
        } else {
          console.log(`[${serviceName}] Trùng thông báo ${msgId}, bỏ qua.`);
        }
        channel.ack(msg);
        return;
      }

      try {
        await onMessage(payload, state);
        if (dedup && msgId !== 'UNKNOWN') {
          processedSet.add(msgId);
          state.processedIds.push(msgId);
        }
        if (statePath) {
          writeJsonFile(statePath, state);
        }
        channel.ack(msg);
      } catch (err) {
        console.error(`[${serviceName}] Lỗi xử lý ${msgId}:`, err.message);
        channel.nack(msg, false, true);
      }
    },
    { noAck: false }
  );

  // Đóng kết nối gọn khi bấm Ctrl+C
  const shutdown = async () => {
    try {
      await channel.close();
      await connection.close();
    } catch (_) {
      // Bỏ qua lỗi nếu kết nối đã đóng
    }
    process.exit(0);
  };

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

module.exports = {
  RABBITMQ_URL,
  EXCHANGE_NAME,
  QUEUES,
  DON_GIA_TIN_CHI,
  DATA_DIR,
  SENT_MESSAGES_FILE,
  formatVND,
  ensureDataDir,
  readJsonFile,
  writeJsonFile,
  parseCliArgs,
  startSubscriber,
};
