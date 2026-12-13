'use strict';

// Chương trình Thời khóa biểu: thêm môn đã đăng ký và in danh sách môn của SV
const { QUEUES, parseCliArgs, startSubscriber } = require('./config');

async function main() {
  const args = parseCliArgs(process.argv.slice(2));
  const sharedQueue = Boolean(args['shared-queue']);

  await startSubscriber({
    serviceName: 'Thời khóa biểu',
    defaultQueue: QUEUES.thoiKhoaBieu,
    sharedQueue,
    ephemeral: Boolean(args.ephemeral),
    dedup: !args['no-dedup'],
    stateFileName: sharedQueue ? null : 'tkb_state.json',
    defaultState: { coursesByStudent: {} },
    onMessage: async (payload, state) => {
      if (!state.coursesByStudent) {
        state.coursesByStudent = {};
      }
      const list = state.coursesByStudent[payload.studentId] || [];
      const entry = `${payload.courseCode} (${payload.credits} TC)`;
      if (!list.includes(entry)) {
        list.push(entry);
      }
      state.coursesByStudent[payload.studentId] = list;

      console.log(
        `[Thời khóa biểu] SV ${payload.studentId} thêm môn ${payload.courseCode} -> DS môn: ${list.join(', ')} [${payload.messageId}]`
      );
    },
  });
}

main().catch((err) => {
  console.error('[Thời khóa biểu] Lỗi:', err.message);
  process.exit(1);
});
