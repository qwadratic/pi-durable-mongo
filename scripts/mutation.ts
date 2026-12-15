// Mutation check: break one guarantee at a time and require the tests to go red.
import { spawnSync } from 'node:child_process';
import { cpSync, mkdtempSync, readFileSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

const root = resolve(import.meta.dirname, '..');
const FENCE = 'replaced writer|cannot append|zombie|fenced';

// Each mutant: the source text to break, its broken form, and the test files that must catch it.
const mutants: { name: string; from: string; to: string; files: string[]; pattern?: string }[] = [
  { name: 'no epoch check', from: '{ _id: this.sessionId, epoch: this.epoch, lastSeq: from }', to: '{ _id: this.sessionId, lastSeq: from }', files: ['test/fence.test.ts', 'test/deferred.test.ts'], pattern: FENCE },
  { name: 'no lastSeq check', from: '{ _id: this.sessionId, epoch: this.epoch, lastSeq: from }', to: '{ _id: this.sessionId, epoch: this.epoch }', files: ['test/hardening.test.ts'] },
  { name: 'no unique index', from: "{ sessionId: 1, seq: 1, part: 1 }, { unique: true }", to: '{ sessionId: 1, seq: 1, part: 1 }', files: ['test/hardening.test.ts'] },
  { name: 'receipts before persist', from: 'await this.persist(added);\n      added.forEach((b, i) => receive(i, b.seq as Seq));', to: 'added.forEach((b, i) => receive(i, b.seq as Seq));\n      await this.persist(added);', files: ['test/hardening.test.ts'] },
  { name: 'no transaction', from: '{ session }', to: '{}', files: ['test/hardening.test.ts'] },
  { name: 'close drops pending after failure', from: "else if (this.mode === 'deferred' && this.pending.length > 0) {", to: 'else if (false) {', files: ['test/hardening.test.ts'] },
];

let survived = 0;
for (const m of mutants) {
  const dir = mkdtempSync(join(tmpdir(), 'pi-mongo-mutant-'));
  for (const p of ['src', 'test', 'package.json']) cpSync(join(root, p), join(dir, p), { recursive: true });
  symlinkSync(join(root, 'node_modules'), join(dir, 'node_modules'));
  const file = join(dir, 'src/storage.ts');
  const source = readFileSync(file, 'utf8');
  if (!source.includes(m.from)) throw new Error(`mutation target not found for "${m.name}": update scripts/mutation.ts`);
  writeFileSync(file, source.replaceAll(m.from, m.to));
  const args = ['--experimental-strip-types', '--test', '--test-timeout=60000', ...(m.pattern ? [`--test-name-pattern=${m.pattern}`] : []), ...m.files];
  const run = spawnSync(process.execPath, args, { cwd: dir, encoding: 'utf8' });
  const failed = run.stdout.match(/^ℹ fail (\d+)/m)?.[1] ?? '0';
  if (process.env.DEBUG_MUTANT) console.log(run.stdout, run.stderr);
  const killed = run.status !== 0;
  console.log(`mutant "${m.name}": exit ${run.status}, failed tests ${failed}, ${killed ? 'killed' : 'SURVIVED'}`);
  if (!killed) survived++;
}
if (survived > 0) { console.error(`${survived} MUTANT(S) SURVIVED: the tests do not depend on that guarantee`); process.exit(1); }
console.log('all mutants killed');
