// WORLDGAP (Paul, 11 Dec 2026, the bill): by day the routine world build runs every 6 minutes (:00, :06, :12 …), not every 2; the cron still fires every 2 (netlify.toml unchanged).
// Offline it never skips (a test runs the same at any minute), as the night rule.
'use strict';
const assert = require('assert'), path = require('path');
const W = require(path.join(__dirname, '../../netlify/functions/charmNestWorldCron.js'));
const at = mi => Date.UTC(2026, 11, 11, 17, mi);
delete process.env.NETLIFY; delete process.env.AWS_LAMBDA_FUNCTION_NAME; delete process.env.K_SERVICE;
assert.deepStrictEqual([0, 2, 4, 6].map(m => W.gapNow(at(m))), [false, false, false, false]); console.log('OK   offline: never skipped');
process.env.NETLIFY = 'true';
assert.deepStrictEqual([0, 2, 4, 6, 8, 10, 12, 58].map(m => W.gapNow(at(m))), [false, true, true, false, true, true, false, true]); console.log('OK   live: the build goes at :00, :06, :12 … and is skipped between');
delete process.env.NETLIFY;
console.log('world-gap: PASS');
