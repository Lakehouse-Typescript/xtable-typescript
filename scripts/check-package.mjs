import { spawnSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import process from 'node:process';
import { fileURLToPath } from 'node:url';

const root = resolve(fileURLToPath(new URL('..', import.meta.url)));
const manifest = JSON.parse(readFileSync(resolve(root, 'package.json'), 'utf8'));

const npmCli = process.env.npm_execpath;
if (!npmCli) {
  throw new Error('Run this check through npm so npm_execpath is available.');
}
const result = spawnSync(process.execPath, [npmCli, 'pack', '--dry-run', '--json', '--ignore-scripts'], {
  cwd: root,
  encoding: 'utf8',
});
if (result.error) {
  throw result.error;
}
if (result.status !== 0 || /invalid and removed/.test(result.stderr)) {
  throw new Error(`npm pack failed with exit code ${result.status}\n${result.stdout}\n${result.stderr}`);
}

const files = new Set(JSON.parse(result.stdout)[0].files.map(({ path }) => path));
const links = [...readFileSync(resolve(root, 'README.md'), 'utf8').matchAll(/\]\((?!https?:|#)([^)#]+)/g)];
const expected = [
  ...Object.values(manifest.bin),
  ...Object.values(manifest.exports).flatMap((entry) =>
    typeof entry === 'string' ? [entry] : Object.values(entry),
  ),
  ...links.map(([, path]) => path),
  'LICENSE',
].map((path) => path.replace(/^\.\//, ''));
const missing = expected.filter((path) => !files.has(path));
if (missing.length > 0) {
  throw new Error(`The npm archive leaves out ${missing.join(', ')}`);
}
if (!readFileSync(resolve(root, manifest.bin.xtable), 'utf8').startsWith('#!/usr/bin/env node\n')) {
  throw new Error('The xtable command needs its first line to run on Linux and macOS');
}
console.log(`The npm archive holds the command, its types and all ${links.length} linked guides.`);
