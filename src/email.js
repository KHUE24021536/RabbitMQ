'use strict';

// Chương trình Email: nhận thông báo đăng ký môn và in thông báo gửi email
const { QUEUES, parseCliArgs, startSubscriber } = require('./config');

async function main() {
  const args = parseCliArgs(process.argv.slice(2));
  await startSubscriber({
    serviceName: 'Email',
    defaultQueue: QUEUES.email,
    sharedQueue: Boolean(args['shared-queue']),
    ephemeral: Boolean(args.ephemeral),
    dedup: !args['no-dedup'],
    stateFileName: args['shared-queue'] ? null : 'email_state.json',
    onMessage: async (payload) => {
      console.log(
        `[Email] Đã gửi email cho SV ${payload.studentId} - môn ${payload.courseCode} (${payload.credits} TC) [${payload.messageId}]`
      );
    },
  });
}

main().catch((err) => {
  console.error('[Email] Lỗi:', err.message);
  process.exit(1);
});
