'use strict';

const crypto = require('crypto');
const readline = require('readline');
const amqp = require('amqplib');
const {
  RABBITMQ_URL,
  EXCHANGE_NAME,
  SENT_MESSAGES_FILE,
  readJsonFile,
  writeJsonFile,
  parseCliArgs,
} = require('./config');

// Danh sách 5 môn mẫu dùng để test khi Học phí tắt (Câu 3)
const BATCH5_COURSES = [
  { studentId: 'SV001', courseCode: 'INT3306', credits: 3 },
  { studentId: 'SV001', courseCode: 'INT2204', credits: 4 },
  { studentId: 'SV001', courseCode: 'INT3115', credits: 3 },
  { studentId: 'SV001', courseCode: 'INT2210', credits: 2 },
  { studentId: 'SV001', courseCode: 'INT3401', credits: 3 },
];

// Tạo mã riêng cho mỗi thông báo
function generateMessageId() {
  const shortHex = crypto.randomBytes(3).toString('hex').toUpperCase();
  return `MSG-${Date.now().toString().slice(-6)}-${shortHex}`;
}

// Đọc danh sách thông báo đã gửi trước đó
function loadHistory() {
  const data = readJsonFile(SENT_MESSAGES_FILE, { messages: [] });
  return Array.isArray(data.messages) ? data.messages : [];
}

// Lưu thông báo mới gửi để khi cần có thể gửi lại
function appendHistory(payload) {
  const history = loadHistory();
  const exists = history.some((m) => m.messageId === payload.messageId);
  if (!exists) {
    history.push(payload);
    writeJsonFile(SENT_MESSAGES_FILE, { messages: history });
  }
}

// Gửi thông báo lên fanout exchange (bật persistent để không mất khi broker khởi động lại)
async function publishPayload(channel, payload, isResend = false) {
  const body = Buffer.from(JSON.stringify(payload), 'utf8');
  channel.publish(EXCHANGE_NAME, '', body, {
    persistent: true,
    contentType: 'application/json',
    messageId: payload.messageId,
  });
  await channel.waitForConfirms();

  if (!isResend) {
    appendHistory(payload);
  }

  const label = isResend ? 'Đã gửi lại' : 'Đã gửi';
  console.log(
    `[Đăng ký] ${label}: ${payload.messageId} | ${payload.studentId} | ${payload.courseCode} | ${payload.credits} tín chỉ`
  );
}

// Tạo object thông báo đăng ký môn
function createPayload(studentId, courseCode, credits, customId) {
  return {
    messageId: customId || generateMessageId(),
    studentId: String(studentId).trim(),
    courseCode: String(courseCode).trim().toUpperCase(),
    credits: Number(credits),
    timestamp: new Date().toISOString(),
  };
}

// Đọc một dòng nhập từ bàn phím
function ask(rl, question) {
  return new Promise((resolve) => rl.question(question, resolve));
}

// Chế độ nhập tay qua menu console
async function runInteractive(channel) {
  const rl = readline.createInterface({ input: process.stdin, output: process.stdout });
  console.log(`[Đăng ký] Đã kết nối RabbitMQ (exchange: ${EXCHANGE_NAME})`);

  let running = true;
  while (running) {
    console.log('\n1. Đăng ký môn mới');
    console.log('2. Gửi lại thông báo cũ');
    console.log('3. Xem lịch sử đã gửi');
    console.log('0. Thoát');

    const choice = (await ask(rl, 'Chọn: ')).trim();
    if (choice === '1') {
      const studentId = (await ask(rl, '  Mã SV (vd SV001): ')).trim() || 'SV001';
      const courseCode = (await ask(rl, '  Mã môn (vd INT3306): ')).trim() || 'INT3306';
      const creditsRaw = (await ask(rl, '  Số tín chỉ (vd 3): ')).trim() || '3';
      const credits = Number(creditsRaw);
      if (!Number.isFinite(credits) || credits <= 0) {
        console.log('  Số tín chỉ không hợp lệ.');
        continue;
      }
      const payload = createPayload(studentId, courseCode, credits);
      await publishPayload(channel, payload, false);
    } else if (choice === '2') {
      const history = loadHistory();
      if (history.length === 0) {
        console.log('  Chưa có thông báo cũ nào.');
        continue;
      }
      history.forEach((m, idx) => {
        console.log(
          `  [${idx + 1}] ${m.messageId} | ${m.studentId} | ${m.courseCode} | ${m.credits} TC`
        );
      });
      const idxRaw = (await ask(rl, '  Chọn số thứ tự muốn gửi lại: ')).trim();
      const idx = Number(idxRaw) - 1;
      if (!Number.isInteger(idx) || idx < 0 || idx >= history.length) {
        console.log('  Số thứ tự không hợp lệ.');
        continue;
      }
      await publishPayload(channel, history[idx], true);
    } else if (choice === '3') {
      const history = loadHistory();
      if (history.length === 0) {
        console.log('  Lịch sử trống.');
      } else {
        history.forEach((m, idx) => {
          console.log(
            `  [${idx + 1}] ${m.messageId} | ${m.studentId} | ${m.courseCode} | ${m.credits} TC`
          );
        });
      }
    } else if (choice === '0') {
      running = false;
    } else {
      console.log('  Lựa chọn không hợp lệ.');
    }
  }
  rl.close();
}

async function main() {
  const args = parseCliArgs(process.argv.slice(2));
  const connection = await amqp.connect(RABBITMQ_URL);
  const channel = await connection.createConfirmChannel();
  await channel.assertExchange(EXCHANGE_NAME, 'fanout', { durable: true });

  try {
    if (args.resend) {
      const targetId = String(args.resend).trim();
      const history = loadHistory();
      const found = history.find((m) => m.messageId === targetId);
      if (!found) {
        throw new Error(`Không tìm thấy thông báo cũ có mã "${targetId}".`);
      }
      await publishPayload(channel, found, true);
    } else if (args.batch5) {
      console.log('[Đăng ký] Gửi 5 môn cho SV001...');
      for (let i = 0; i < BATCH5_COURSES.length; i += 1) {
        const item = BATCH5_COURSES[i];
        const customId = args.prefix ? `${args.prefix}-${i + 1}` : undefined;
        const payload = createPayload(item.studentId, item.courseCode, item.credits, customId);
        await publishPayload(channel, payload, false);
      }
    } else if (args.student || args.course || args.credits) {
      const studentId = args.student || 'SV001';
      const courseCode = args.course || 'INT3306';
      const credits = Number(args.credits || 3);
      if (!Number.isFinite(credits) || credits <= 0) {
        throw new Error('Tham số --credits phải lớn hơn 0.');
      }
      const payload = createPayload(studentId, courseCode, credits, args.id);
      await publishPayload(channel, payload, false);
    } else {
      await runInteractive(channel);
    }
  } finally {
    await channel.close();
    await connection.close();
  }
}

main().catch((err) => {
  console.error('[Đăng ký] Lỗi:', err.message);
  process.exit(1);
});
