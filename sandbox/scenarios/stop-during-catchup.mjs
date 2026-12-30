import { corehub, fakeNow } from '../lib/stack.mjs';
import { sleep, utc } from '../lib/util.mjs';
import { at, commandTimes, harmlessJob, iso, mustCreate } from './dst-lib.mjs';

// Outside DST: two daily jobs fire while Chronos is stopped. The next start replays them one
// after the other, and is stopped while Core Hub still holds the answer to the first replay.
// Uvicorn then closes the port of Chronos and waits for that request, so the second replay
// cannot run in this incarnation: it belongs to the one after.
const T0 = '2026-06-10T12:00:00Z';
const T1 = '2026-06-10T12:40:00Z';
const T2 = '2026-06-10T12:45:00Z';
const HOLD_MS = 20000;
const FIRST = 'auto-replay-first';
const SECOND = 'auto-replay-second';

export default {
  name: 'stop-during-catchup',
  description: 'Two jobs miss their fire times; Chronos is stopped during the first replay and the second one runs at the next start, each exactly once',
  async run(ctx) {
    let inst = await ctx.startInstance({ label: 'stop-catchup', tz: 'UTC', clockUtc: T0 });
    let api = ctx.api(inst);
    const first = await mustCreate(api, harmlessJob('daily 12:30 UTC', '30 12 * * *', FIRST));
    const second = await mustCreate(api, harmlessJob('daily 12:31 UTC', '31 12 * * *', SECOND));
    if (fakeNow(inst) > at('2026-06-10T12:25:00Z')) {
      ctx.check('setup: first incarnation ended before the fire times', false, utc(fakeNow(inst)));
      return;
    }

    const since = await corehub.mark();
    const runsOf = async pipeline => commandTimes(await ctx.calls(since, { tag: inst.tag }), pipeline, 'sync/stop').map(iso);
    await corehub.addFault({ mode: 'slow', delayMs: HOLD_MS, count: 1, match: { path: `/pipelines/${FIRST}/commands/sync/stop` } });
    inst = await ctx.restartInstance(inst, { clockUtc: T1, graceSec: 5 });
    ctx.note(`second start ready at ${utc(fakeNow(inst))}, stopping it during the first replay`);
    await sleep(3000);
    inst = await ctx.restartInstance(inst, { clockUtc: T2, graceSec: 60 });
    api = ctx.api(inst);
    ctx.note(`third start ready at ${utc(fakeNow(inst))}`);
    await sleep(15000);

    const evidence = {
      firstRuns: await runsOf(FIRST),
      secondRuns: await runsOf(SECOND),
      first: (await api.getJob(first.id)).json,
      second: (await api.getJob(second.id)).json,
    };
    ctx.save('summary.json', evidence);
    const thirdStart = at(T2) - 60000;
    ctx.check('the replay in progress at the stop runs once', evidence.firstRuns.length === 1 && at(evidence.firstRuns[0]) < thirdStart, `runs ${evidence.firstRuns.join(', ') || 'none'}`);
    ctx.check('the replay not started at the stop runs once, after the next start', evidence.secondRuns.length === 1 && at(evidence.secondRuns[0]) >= thirdStart, `runs ${evidence.secondRuns.join(', ') || 'none'}`);
    ctx.check('neither run is recorded as failed', [evidence.first, evidence.second].every(j => j.last_successful_run && !j.last_error_message), `errors ${evidence.first.last_error_message}, ${evidence.second.last_error_message}`);
    ctx.check('API next_run is the fire of the next day', String(evidence.first.next_run).startsWith('2026-06-11T12:30') && String(evidence.second.next_run).startsWith('2026-06-11T12:31'), `${evidence.first.next_run}, ${evidence.second.next_run}`);
  },
};
