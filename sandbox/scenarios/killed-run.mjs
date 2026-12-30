import { jobSpec } from '../lib/chronos.mjs';
import { corehub, fakeNow } from '../lib/stack.mjs';
import { sleep, utc } from '../lib/util.mjs';
import { at, harmlessJob, mustCreate } from './dst-lib.mjs';

// A snapshot and a stop fire at 12:30 UTC, and Core Hub holds both answers for longer than the grace period
// of `docker stop`: Chronos is killed before it can store how the runs ended. The next start sends the stop
// again, which changes nothing, and never the snapshot.
const T0 = '2026-06-10T12:29:00Z';
const T1 = '2026-06-10T12:35:00Z';
const HOLD_MS = 30000;
const SNAPSHOT = 'auto-killed-snapshot';
const STOP = 'auto-killed-stop';

export default {
  name: 'killed-run',
  description: 'Chronos is killed while a snapshot and a stop are in progress: the next start repeats the stop only, and shows the snapshot as failed with an unknown outcome',
  async run(ctx) {
    let inst = await ctx.startInstance({ label: 'killed-run', tz: 'UTC', clockUtc: T0 });
    let api = ctx.api(inst);
    const snapshot = await mustCreate(api, jobSpec('pipeline_snapshot', { name: 'snapshot 12:30', cron_expression: '30 12 * * *', pipeline_id: SNAPSHOT }));
    const stop = await mustCreate(api, harmlessJob('stop 12:30', '30 12 * * *', STOP));
    const since = await corehub.mark();
    for (const pipeline of [SNAPSHOT, STOP]) {
      await corehub.addFault({ mode: 'slow', delayMs: HOLD_MS, count: 1, match: { path: `/pipelines/${pipeline}/commands/` } });
    }
    const commands = async pipeline => (await ctx.calls(since, { tag: inst.tag }))
      .filter(e => e.kind === 'http' && e.method === 'POST' && e.path.startsWith(`/pipelines/${pipeline}/commands/`)).map(e => `${e.path} at ${e.fakeTs || e.ts}`);
    while (fakeNow(inst) < at('2026-06-10T12:30:04Z')) await sleep(500);
    const jobs = await Promise.all([snapshot, stop].map(async ({ id }) => (await api.getJob(id)).json));
    ctx.check('setup: both runs are in progress, without an outcome', jobs.every(j => !j.last_run) && fakeNow(inst) < at('2026-06-10T12:30:15Z'), `last_run ${jobs.map(j => j.last_run)} at ${utc(fakeNow(inst))}`);

    inst = await ctx.restartInstance(inst, { clockUtc: T1, graceSec: 3 });
    api = ctx.api(inst);
    await sleep(20000); // the fake Core Hub logs a command it holds once it lets it go
    const after = { snapshot: await commands(SNAPSHOT), stop: await commands(STOP), job: (await api.getJob(snapshot.id)).json };
    ctx.save('summary.json', after);
    ctx.check('the snapshot is not sent again', after.snapshot.length === 1, after.snapshot.join(', '));
    ctx.check('the stop is sent again', after.stop.length === 2, after.stop.join(', '));
    ctx.check('the snapshot shows as failed with an unknown outcome', String(after.job.last_error_message).includes('outcome is unknown') && !!after.job.last_run && !after.job.last_successful_run, `${after.job.last_run}: ${after.job.last_error_message}`);
  },
};
