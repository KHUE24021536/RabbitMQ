'use strict';

// Chương trình Học phí: tính học phí = số tín chỉ × đơn giá, chống cộng trùng theo messageId
const {
  QUEUES,
  DON_GIA_TIN_CHI,
  formatVND,
  parseCliArgs,
  startSubscriber,
} = require('./config');

async function main() {
  const args = parseCliArgs(process.argv.slice(2));
  const ephemeral = Boolean(args.ephemeral);
  const sharedQueue = Boolean(args['shared-queue']);
  const dedup = !args['no-dedup'];

  await startSubscriber({
    serviceName: 'Học phí',
    defaultQueue: QUEUES.hocPhi,
    sharedQueue,
    ephemeral,
    dedup,
    // Lưu trạng thái để giữ tổng tiền và danh sách mã đã xử lý khi khởi động lại
    stateFileName: sharedQueue || ephemeral ? null : 'hoc_phi_state.json',
    defaultState: { totalsByStudent: {} },
    onMessage: async (payload, state) => {
      if (!state.totalsByStudent) {
        state.totalsByStudent = {};
      }
      const prevTotal = state.totalsByStudent[payload.studentId] || 0;
      const addedFee = Number(payload.credits) * DON_GIA_TIN_CHI;
      const newTotal = prevTotal + addedFee;
      state.totalsByStudent[payload.studentId] = newTotal;

      console.log(
        `[Học phí] SV ${payload.studentId} đăng ký ${payload.courseCode} (${payload.credits} TC) -> +${formatVND(addedFee)} | Tổng học phí: ${formatVND(newTotal)} [${payload.messageId}]`
      );
    },
    onDuplicate: (payload, state) => {
      const currentTotal = (state.totalsByStudent && state.totalsByStudent[payload.studentId]) || 0;
      console.log(
        `[Học phí] Trùng thông báo ${payload.messageId} -> Bỏ qua, tổng học phí SV ${payload.studentId} giữ nguyên: ${formatVND(currentTotal)}`
      );
    },
  });
}

main().catch((err) => {
  console.error('[Học phí] Lỗi:', err.message);
  process.exit(1);
});
