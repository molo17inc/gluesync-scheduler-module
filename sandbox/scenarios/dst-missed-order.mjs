import { jobSpec } from '../lib/chronos.mjs';
import { corehub, fakeNow } from '../lib/stack.mjs';
import { sleep, utc } from '../lib/util.mjs';
import { at, commandTimes, iso, mustCreate, ROME } from './dst-lib.mjs';

// The clocks go back during the night of 2026-10-25: 03:00 CEST (01:00Z) becomes 02:00 CET. Chronos is
// stopped at 02:20 CEST and misses an enter at 02:50 CEST (00:50Z) and its exit at 02:10 CET (01:10Z).
// By the wall clock the exit seems to come first. Replayed first, it drops the enter as already undone.
const T0 = '2026-10-25T00:20:00Z';
const T1 = '2026-10-25T01:30:00Z';
const PIPELINE = 'auto-missed-order';

export default {
  name: 'dst-missed-order',
  description: 'Chronos is down while the clocks go back and misses an enter and then an exit maintenance in the repeated hour: they are replayed in that order',
  async run(ctx) {
    let inst = await ctx.startInstance({ label: 'missed-order', tz: ROME, clockUtc: T0 });
    const api = ctx.api(inst);
    const exit = await mustCreate(api, jobSpec('pipeline_exit_maintenance', { name: 'exit 02:10', cron_expression: '10 2 * * *', pipeline_id: PIPELINE }));
    const enter = await mustCreate(api, jobSpec('pipeline_enter_maintenance', { name: 'enter 02:50', cron_expression: '50 2 * * *', pipeline_id: PIPELINE }));
    const due = [enter, exit].map(({ job }) => iso(at(job.next_run)));
    ctx.check('setup: the enter is due before the clocks go back, the exit after', due[0] === '2026-10-25T00:50:00.000Z' && due[1] === '2026-10-25T01:10:00.000Z', due.join(', '));
    if (fakeNow(inst) > at('2026-10-25T00:45:00Z')) {
      ctx.check('setup: first incarnation ended before the fire times', false, utc(fakeNow(inst)));
      return;
    }

    const since = await corehub.mark();
    inst = await ctx.restartInstance(inst, { clockUtc: T1, graceSec: 5 });
    await sleep(15000);
    const calls = await ctx.calls(since, { tag: inst.tag });
    const [entered, exited] = ['maintenance/enter', 'maintenance/exit'].map(action => commandTimes(calls, PIPELINE, action));
    ctx.save('summary.json', { entered: entered.map(iso), exited: exited.map(iso) });
    ctx.check('both missed runs are replayed once', entered.length === 1 && exited.length === 1, `${entered.length} enter, ${exited.length} exit`);
    ctx.check('the enter is replayed before its exit', entered[0] <= exited[0], `enter ${entered.map(iso)}, exit ${exited.map(iso)}`);
  },
};
