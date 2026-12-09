/*  cloud-run/charm-nest/stage.cjs <empty-dir> — lays out what the Cloud Run image is built from, and nothing else:
 *    the repository's root *.js (the page's shared modules the functions load), vendor/, lib/, netlify/functions/ and this folder's server, worker and
 *    Dockerfile, plus a package.json holding only the packages these functions use, at the versions the root package.json asks for.
 *  Only files git tracks or would track are copied (git's own ignore rules apply), so an ignored secret (netlify/functions/secrets/, a *PrivateKey* file)
 *  can never reach the image; a path naming secrets, a private key or a .env is refused besides.                                                          */
"use strict";
const fs = require("fs"), path = require("path"), { execFileSync } = require("child_process");
const root = path.resolve(__dirname, "..", ".."), out = path.resolve(process.argv[2] || "");
/** The npm packages the served functions require (tests/charm-nest/cloud-run-adapter.cjs checks this against their require graphs). */
const PACKAGES = ["firebase-admin", "@google-cloud/firestore", "@google-cloud/storage", "@resvg/resvg-js", "node-fetch"];
const KEEP = p => !p.includes("/") ? /\.js$/.test(p) : /^(vendor|lib|netlify\/functions)\//.test(p);
const NEVER = p => /(^|\/)(secrets|node_modules)\//i.test(p) || /privatekey/i.test(p) || /(^|\/)\.env/i.test(p);

function stage() {
  if (!process.argv[2]) { console.error("usage: node cloud-run/charm-nest/stage.cjs <empty-dir>"); process.exit(2); }
  if (fs.existsSync(out) && fs.readdirSync(out).length) { console.error("stage: " + out + " is not empty"); process.exit(2); }
  const tracked = execFileSync("git", ["-C", root, "ls-files", "-z", "--cached", "--others", "--exclude-standard"], { encoding: "utf8", maxBuffer: 64 * 1024 * 1024 }).split("\0").filter(Boolean);
  const files = tracked.filter(p => KEEP(p) && !NEVER(p) && fs.existsSync(path.join(root, p)));
  for (const p of files) { const to = path.join(out, p); fs.mkdirSync(path.dirname(to), { recursive: true }); fs.copyFileSync(path.join(root, p), to); }
  for (const f of ["server.cjs", "worker.cjs"]) { const to = path.join(out, "cloud-run", "charm-nest", f); fs.mkdirSync(path.dirname(to), { recursive: true }); fs.copyFileSync(path.join(__dirname, f), to); }
  fs.copyFileSync(path.join(__dirname, "Dockerfile"), path.join(out, "Dockerfile"));
  const rootPkg = JSON.parse(fs.readFileSync(path.join(root, "package.json"), "utf8")), deps = {};
  for (const n of PACKAGES) { const v = (rootPkg.dependencies || {})[n]; if (!v) { console.error("stage: the root package.json has no " + n); process.exit(1); } deps[n] = v; }
  fs.writeFileSync(path.join(out, "package.json"), JSON.stringify({ name: "charm-nest-cloud-run", private: true, description: "The charm-nest Netlify functions on Cloud Run (cloud-run/charm-nest/README.md)", dependencies: deps }, null, 2) + "\n");
  fs.writeFileSync(path.join(out, ".gcloudignore"), "node_modules/\n");
  console.log(`staged ${files.length} files and the server into ${out}`);
}
module.exports = { PACKAGES, KEEP, NEVER };
if (require.main === module) stage();
