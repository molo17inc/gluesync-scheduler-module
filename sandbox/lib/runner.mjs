import fs from 'node:fs';
import path from 'node:path';
import { ScenarioContext } from './context.mjs';
import { env } from './env.mjs';
import { evaluate, loadKnown } from './gate.mjs';
import { writeReport } from './report.mjs';
import { adoptMain, corehub, instances, up } from './stack.mjs';
import { docker, nowIso, say, setLogFile } from './util.mjs';
import { scenarios } from '../scenarios/index.mjs';

export const listScenarios = () => {
  scenarios.forEach(s => process.stdout.write(`${s.name.padEnd(28)} ${s.description}\n`));
};

const pickScenarios = names => {
  if (!names.length) return scenarios;
  return names.map(n => {
    const s = scenarios.find(x => x.name === n);
    if (!s) throw new Error(`unknown scenario "${n}"; known: ${scenarios.map(x => x.name).join(', ')}`);
    return s;
  });
};

const stackUp = async () => {
  const hubOk = await corehub.isUp().catch(() => false);
  const running = hubOk ? (await docker(['inspect', '-f', '{{.Config.Image}}', env.mainContainer])).out : '';
  if (!hubOk || running !== env.chronosImageTag()) {
    say(hubOk ? `main Chronos is ${running || 'missing'}, bringing the sandbox to ${env.chronosImageTag()}` : 'sandbox is not running, starting it');
    await up();
    return;
  }
  await adoptMain();
};

export const runScenarios = async ({ names, keep, concurrency, patterns }) => {
  const selected = pickScenarios(names);
  await stackUp();
  const stamp = nowIso().replace(/[:.]/g, '-').slice(0, 19);
  // Cut: a file name takes 255 bytes at most, and a CI shard's list alone is close to that.
  const label = names.length ? names.join('+').slice(0, 100) : 'all';
  const dir = path.join(env.reportsDir, `${stamp}-${label}`);
  fs.mkdirSync(dir, { recursive: true });
  setLogFile(path.join(dir, 'run.log'));
  const main = instances.get('main');
  const run = {
    startedAt: nowIso(),
    finishedAt: null,
    // A subset of a matrix cannot say that a known finding is gone (lib/gate.mjs).
    partial: !!patterns,
    config: {
      project: env.name,
      'Chronos image': env.imageSpec + (env.apscheduler ? ` (apscheduler ${env.apscheduler})` : ''),
      'overlay image': env.chronosImageTag(),
      TLS: env.tls,
      ports: `Core Hub ${env.ports.corehub}, Chronos ${env.ports.chronos}, fake admin ${env.ports.admin}`,
      'main instance TZ': main?.tz || 'Europe/Rome',
    },
    scenarios: [],
  };
  say(`report: ${dir}`);

  for (const sc of selected) {
    const sdir = path.join(dir, sc.name);
    const ctx = new ScenarioContext({ name: sc.name, description: sc.description, dir: sdir, options: { keep, concurrency, patterns } });
    say(`== ${sc.name}: ${sc.description}`);
    await corehub.post('/__sandbox/reset');
    const since = await ctx.mark();
    const began = Date.now();
    let error;
    try {
      await sc.run(ctx);
    } catch (e) {
      error = e.stack || String(e);
      say(`  scenario error: ${e.message}`);
    }
    try {
      await corehub.post('/__sandbox/reset');
      if (!(await corehub.isUp().catch(() => false))) await corehub.post('/__sandbox/up');
      await ctx.finalize({ keep, since });
    } catch (e) {
      say(`  finalize error: ${e.message}`);
    }
    run.scenarios.push({
      name: sc.name,
      description: sc.description,
      dir: sdir,
      durationMs: Date.now() - began,
      checks: ctx.checks,
      findings: ctx.findings,
      notes: ctx.notes,
      error,
    });
    writeReport(dir, run);
  }
  run.finishedAt = nowIso();
  writeReport(dir, run);
  // Exit status: see lib/gate.mjs. Known findings do not fail the run, anything else wrong does.
  const { scenarios: judged, problems } = evaluate(run, loadKnown());
  const count = st => judged.filter(s => s.status === st).length;
  say(`done: ${count('PASS')} pass, ${count('KNOWN')} with known findings only, ${count('FAIL')} fail, ${count('ERROR')} error. Report: ${path.join(dir, 'report.md')}`);
  problems.forEach(p => say(`  PROBLEM ${p}`));
  if (problems.length) process.exitCode = 1;
};
