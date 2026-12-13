'use strict';

// Chương trình Thống kê sĩ số (Câu 4): lắng nghe cùng exchange mà không cần sửa Đăng ký
const { QUEUES, parseCliArgs, startSubscriber } = require('./config');

async function main() {
  const args = parseCliArgs(process.argv.slice(2));

  await startSubscriber({
    serviceName: 'Thống kê sĩ số',
    defaultQueue: QUEUES.thongKe,
    sharedQueue: Boolean(args['shared-queue']),
    ephemeral: Boolean(args.ephemeral),
    dedup: !args['no-dedup'],
    stateFileName: 'thong_ke_state.json',
    defaultState: { studentsByCourse: {} },
    onMessage: async (payload, state) => {
      if (!state.studentsByCourse) {
        state.studentsByCourse = {};
      }
      const students = state.studentsByCourse[payload.courseCode] || [];
      if (!students.includes(payload.studentId)) {
        students.push(payload.studentId);
      }
      state.studentsByCourse[payload.courseCode] = students;

      const summary = Object.entries(state.studentsByCourse)
        .map(([course, list]) => `${course}: ${list.length} SV (${list.join(', ')})`)
        .join(' | ');

      console.log(
        `[Thống kê sĩ số] ${payload.studentId} đăng ký ${payload.courseCode} -> Sĩ số: ${summary} [${payload.messageId}]`
      );
    },
  });
}

main().catch((err) => {
  console.error('[Thống kê sĩ số] Lỗi:', err.message);
  process.exit(1);
});
