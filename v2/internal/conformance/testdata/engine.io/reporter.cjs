// The spec reporter of mocha, which also prints each failed attempt of a repeated test.
const { Spec } = require("mocha").reporters;

module.exports = class extends Spec {
  constructor(runner, options) {
    super(runner, options);
    runner.on("retry", (test, error) => console.log(`retry: ${test.title}: ${error.message}`));
  }
};
