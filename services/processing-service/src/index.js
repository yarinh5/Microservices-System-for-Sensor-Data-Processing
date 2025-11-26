const { startProcessing } = require("./processing");

startProcessing().catch((err) => {
  // eslint-disable-next-line no-console
  console.error("Processing service failed to start:", err);
  process.exit(1);
});


