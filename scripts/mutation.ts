// Mutation check: remove the epoch term of the fence and require the fence tests to go red.
import { spawnSync } from 'node:child_process';
import { cpSync, mkdtempSync, readFileSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

const root = resolve(import.meta.dirname, '..');
const dir = mkdtempSync(join(tmpdir(), 'pi-mongo-mutant-'));
for (const p of ['src', 'test', 'package.json']) cpSync(join(root, p), join(dir, p), { recursive: true });
symlinkSync(join(root, 'node_modules'), join(dir, 'node_modules'));

const file = join(dir, 'src/storage.ts');
const source = readFileSync(file, 'utf8');
const target = '{ _id: this.sessionId, epoch: this.epoch, lastSeq: from }';
if (!source.includes(target)) throw new Error('mutation target not found: update scripts/mutation.ts');
writeFileSync(file, source.replace(target, '{ _id: this.sessionId, lastSeq: from }'));

const run = spawnSync(process.execPath, ['--experimental-strip-types', '--test', '--test-timeout=60000', '--test-name-pattern=replaced writer|cannot append|zombie|fenced', 'test/fence.test.ts', 'test/deferred.test.ts'], { cwd: dir, encoding: 'utf8' });
const failed = (run.stdout.match(/^ℹ fail (\d+)/m)?.[1] ?? '0');
if (process.env.DEBUG_MUTANT) console.log(run.stdout, run.stderr);
console.log(`mutant (no epoch check): exit ${run.status}, failed tests ${failed}`);
if (run.status === 0) { console.error('MUTANT SURVIVED: the fence tests do not depend on the epoch check'); process.exit(1); }
console.log('mutant killed');
