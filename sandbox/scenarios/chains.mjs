import { jobSpec } from '../lib/chronos.mjs';
import { corehub } from '../lib/stack.mjs';
import { sleep } from '../lib/util.mjs';
import { ents, pipelineState, ranFailed, setEntity, waitCalls } from './common.mjs';

const chronosHooks = async () => (await corehub.state()).webhooks.chronos || [];

const snapshotMs = 7000;
const resumeMs = 12000; // two reads of the status, 5 s apart, fall before CDC resumes

// Each kind of step has its own pipelines, so the kinds run side by side.
const checkWaits = async (ctx, api, kind) => {
  const pipeline = `auto-${kind}`;
  const nextPipeline = `auto-after-${kind}`;
  for (const id of [pipeline, nextPipeline]) await corehub.post('/__sandbox/pipelines', { id });
  const [quick, slowest, ...others] = ents(pipeline, 1, 2, 3, 4);
  await setEntity(pipeline, quick, { snapshotMs: 500 });
  await setEntity(pipeline, slowest, { snapshotMs, resumeMs });
  if (kind !== 'pipeline') await setEntity(pipeline, others[0], { migrating: true }); // never ends, and must not matter
  if (kind === 'pipeline') await setEntity(pipeline, others[1], { snapshotOnly: true }); // not waited for to run CDC
  const members = kind === 'pipeline' ? [quick, slowest, ...others] : [quick, slowest];
  const target = { pipeline_id: pipeline, ...{ group: { group_ids: ['grp-a'] }, entity: { entity_ids: [quick, slowest] } }[kind] };
  const next = { task_type: 'pipeline_stop', pipeline_id: nextPipeline, execution_mode: 'sync', webhook_timeout_seconds: 30 };
  const isNext = i => i.path.startsWith(`/pipelines/${nextPipeline}/commands/sync/stop`);
  const command = verb => `/pipelines/${pipeline}/commands/sync/${verb}${kind === 'group' ? '-group' : ''}`;
  const steps = [
    { verb: 'stop', last: 'stop', active: true, least: 0 },
    { verb: 'stop', last: 'stop', active: false, least: 0 },
    { verb: 'start', last: 'start', active: false, least: 0 },
    { verb: 'start', last: 'start', active: true, least: 0 },
    { verb: 'start', last: 'start', active: false, with_snapshot: true, least: snapshotMs + resumeMs },
    { verb: 'snapshot', last: 'one-time-snapshot', active: true, least: snapshotMs },
    // Only a group redo can leave the snapshot out.
    ...(kind === 'group' ? [{ verb: 'redo', last: 'redo', active: true, least: 0 }] : []),
    { verb: 'redo', last: 'redo', active: true, with_snapshot: true, least: snapshotMs + resumeMs },
    { verb: 'snapshot', last: 'one-time-snapshot', active: true, least: snapshotMs, chained: true },
  ];
  for (const { verb, last, active, least, chained, with_snapshot = false } of steps) {
    const type = `${kind}_${verb}`;
    const label = `${chained ? 'async chained ' : ''}${type}${with_snapshot ? ' with snapshot' : ''} on ${active ? 'running' : 'stopped'} entities`;
    for (const e of members) await setEntity(pipeline, e, { active, migrating: false });
    const spec = { ...target, with_snapshot };
    const job = await api.createJob(
      chained
        ? jobSpec('pipeline_stop', { name: label, pipeline_id: 'pl-orders', chained_events: [{ ...spec, task_type: type, execution_mode: 'async' }, next] })
        : jobSpec(type, { name: label, ...spec, chained_events: [next] }),
    );
    const hookIds = (await chronosHooks()).map(h => h.id);
    const from = await ctx.mark();
    await api.runJob(job.json?.id);
    const { items } = await waitCalls(ctx, from, 'chronos', all => all.some(isNext), { timeoutMs: 45000, only: /^POST/ });
    const sent = items.findLast(i => i.path.split('?')[0] === command(last));
    const followed = items.find(isNext);
    const waited = sent && followed ? new Date(followed.ts) - new Date(sent.ts) : undefined;
    ctx.check(`a sync event after ${label} runs ${least ? 'when the last entity is done' : 'without waiting for an event'}`, waited >= least && waited < least + 8000, `sent ${waited} ms after ${last}`);
    const eventIds = (job.json?.chained_events || []).map(e => `chronos-sync-${e.id}`);
    ctx.check(`no Core Hub webhook is registered after ${label}`, eventIds.length > 0 && !eventIds.some(id => hookIds.includes(id)), JSON.stringify(hookIds));
  }

  // ---- a snapshot stopped before its end, or before its first page, fails the event after it
  for (const [when, stopAfter] of [['before its first page', 1500], ['half-way', 5000]]) {
    const half = await api.createJob(jobSpec(`${kind}_snapshot`, { name: `${kind} snapshot stopped ${when}`, ...target, chained_events: [next] }));
    const from = await ctx.mark();
    await api.runJob(half.json?.id);
    await sleep(stopAfter);
    await corehub.post(`/__sandbox/stop-snapshot/${pipeline}/${slowest}`);
    await sleep(8000);
    const status = (await api.get('chain status after a stopped snapshot', `/api/jobs/${half.json?.id}/chain-status`)).json;
    const after = (await ctx.calls(from, { tag: 'chronos', only: /^POST/ })).filter(isNext);
    ctx.check(`${kind} snapshot stopped ${when} fails the sync event after it`, String(status?.chain_error).includes(`the snapshot of ${slowest} stopped before its end`) && after.length === 0, `chain_error=${status?.chain_error}; calls ${after.length}`);
  }
};

export default {
  name: 'chains',
  description: 'Chained events: async and sync, the wait for each kind of preceding step, webhook registration lifecycle, failure propagation, group events, timeout',
  async run(ctx) {
    const { api } = await ctx.resetMain();
    ctx.usedMain = true;
    const only = /commands\//;

    // ---- sync chain on two pipelines: pl-orders leaves maintenance, then (after Core Hub reports it) pl-maint-a stops, async maintenance on pl-extra
    await corehub.setMaintenance('pl-orders', true);
    const created = await api.createJob(
      jobSpec('pipeline_exit_maintenance', {
        name: 'chain parent',
        pipeline_id: 'pl-orders',
        chained_events: [
          { task_type: 'pipeline_stop', pipeline_id: 'pl-maint-a', execution_mode: 'sync', webhook_timeout_seconds: 60 },
          { task_type: 'pipeline_enter_maintenance', pipeline_id: 'pl-extra', execution_mode: 'async' },
        ],
      }),
    );
    ctx.check('job with chained events is created (201)', created.status === 201 && created.json?.chained_events?.length === 2, `HTTP ${created.status} ${JSON.stringify(created.json?.chained_events?.map(e => [e.position, e.task_type, e.execution_mode]))}`);
    const parent = created.json;
    const syncEvent = parent?.chained_events?.[0];
    let hooks = await chronosHooks();
    ctx.check('a persistent Core Hub webhook is registered for the sync event', hooks.length === 1 && hooks[0].id === `chronos-sync-${syncEvent?.id}`, JSON.stringify(hooks.map(h => h.id)));
    const hook = hooks[0] || {};
    ctx.check('the webhook listens for the end of the parent step, on the pipeline of the parent', JSON.stringify(hook.enabledEvents) === JSON.stringify(['PIPELINE_EXIT_MAINTENANCE']) && JSON.stringify(hook.pipelineFilter) === JSON.stringify(['pl-orders']), JSON.stringify({ e: hook.enabledEvents, p: hook.pipelineFilter }));
    ctx.check('the webhook calls back through the {{chronos_address}} template with EXT_MODULE and X-Event-ID', hook.webhookUrl === '{{chronos_address}}/api/webhooks/notify' && hook.customHeaders?.EXT_MODULE === 'chronos' && hook.customHeaders?.['X-Event-ID'] === String(syncEvent?.id), JSON.stringify({ url: hook.webhookUrl, h: hook.customHeaders }));

    const since = await ctx.mark();
    const run = await api.runJob(parent.id);
    ctx.check('parent run succeeds and reports the chain as started', run.status === 200 && run.json?.chain_started === true, `HTTP ${run.status} ${JSON.stringify(run.json)}`);
    const seq = await waitCalls(ctx, since, 'chronos', items => items.filter(i => i.method === 'POST' && only.test(i.path)).length >= 3, { timeoutMs: 25000, only: /^POST \/pipelines/ });
    const chainPosts = seq.items.filter(i => i.method === 'POST' && only.test(i.path));
    const ordered = chainPosts.filter(i => !i.path.startsWith('/pipelines/pl-extra/'));
    ctx.expectCalls('chain order: the parent leaves maintenance, then the sync stop on the other pipeline', ordered, ['POST /pipelines/pl-orders/commands/maintenance/exit', 'POST /pipelines/pl-maint-a/commands/sync/stop']);
    const asyncCalls = chainPosts.filter(i => i.path.startsWith('/pipelines/pl-extra/'));
    ctx.check('the trailing async chained event (enter maintenance on pl-extra) is executed', asyncCalls.length === 1, `${asyncCalls.length} call(s) to pl-extra`, {
      finding: {
        id: 'trailing-async-chained-event-dropped',
        title: 'An async chained event placed after the last awaited step never runs',
        severity: 'defect',
        detail: 'ChainExecutionService starts async events with asyncio.create_task() and does not await them. JobService runs the chain with asyncio.run() on a worker thread, which cancels pending tasks as soon as execute_chain returns, so an async event with nothing awaited after it is cancelled before it sends its request.',
        evidence: { chainCalls: ctx.describe(chainPosts) },
      },
    });
    const deliveries = (await corehub.log({ since, kind: 'webhook' })).filter(e => e.hook === `chronos-sync-${syncEvent?.id}`);
    ctx.check('the sync event waits for the Core Hub callback', deliveries.length >= 1 && new Date(ordered[1]?.ts) >= new Date(deliveries[0].ts), `callback ${deliveries[0]?.ts}, sync event ${ordered[1]?.ts}`);
    ctx.check('Core Hub delivered the callback to Chronos (HTTP 200, one acknowledged)', deliveries.length >= 1 && deliveries.every(d => d.status === 200) && deliveries.some(d => String(d.res).includes('"acknowledged":true')), `${deliveries.length} deliveries: ${deliveries.map(d => `${d.status} ${d.res}`).join(' | ')}`);
    const status = await api.get('chain status', `/api/jobs/${parent.id}/chain-status`);
    ctx.check('chain-status reports chained events and no error', status.status === 200 && status.json?.has_chained_events === true && !status.json?.chain_error, JSON.stringify(status.json));

    // ---- update: replacing the chain re-registers webhooks; clearing it removes them
    const upd = await api.put('replace chain', `/api/jobs/${parent.id}`, { chained_events: [{ task_type: 'pipeline_start', pipeline_id: 'pl-orders', execution_mode: 'sync' }] });
    hooks = await chronosHooks();
    ctx.check('replacing the chained events swaps the registered webhook', upd.status === 200 && hooks.length === 1 && hooks[0].id === `chronos-sync-${upd.json?.chained_events?.[0]?.id}`, `HTTP ${upd.status} hooks ${JSON.stringify(hooks.map(h => h.id))}`);
    await api.put('move the parent', `/api/jobs/${parent.id}`, { pipeline_id: 'pl-maint-b' });
    hooks = await chronosHooks();
    ctx.check('moving the parent to another pipeline moves the webhook of its chain', hooks.length === 1 && JSON.stringify(hooks[0].pipelineFilter) === JSON.stringify(['pl-maint-b']), JSON.stringify(hooks.map(h => [h.id, h.pipelineFilter])));
    const clear = await api.put('clear chain', `/api/jobs/${parent.id}`, { chained_events: [] });
    hooks = await chronosHooks();
    ctx.check('clearing the chained events removes the webhook from Core Hub', clear.status === 200 && hooks.length === 0, `HTTP ${clear.status} hooks ${JSON.stringify(hooks.map(h => h.id))}`);

    // ---- delete removes webhooks
    const again = await api.createJob(jobSpec('pipeline_exit_maintenance', { name: 'chain to delete', pipeline_id: 'pl-orders', chained_events: [{ task_type: 'pipeline_start', pipeline_id: 'pl-orders', execution_mode: 'sync' }] }));
    ctx.check('a second sync chain registers its webhook', (await chronosHooks()).length === 1, '');
    await api.deleteJob(again.json?.id);
    ctx.check('deleting the job removes its webhooks from Core Hub', (await chronosHooks()).length === 0, JSON.stringify((await chronosHooks()).map(h => h.id)));

    // ---- parent failure stops the chain
    await corehub.setMaintenance('pl-maint-b', true);
    const failing = await api.createJob(jobSpec('pipeline_start', { name: 'chain parent fails', pipeline_id: 'pl-maint-b', chained_events: [{ task_type: 'pipeline_stop', pipeline_id: 'pl-orders', execution_mode: 'async' }] }));
    const mark2 = await ctx.mark();
    const failRun = await api.runJob(failing.json?.id);
    await sleep(3000);
    const after = await ctx.calls(mark2, { tag: 'chronos', only: /^POST/ });
    ctx.check('a failing parent does not start its chain', ranFailed(failRun) && !after.some(c => c.path === '/pipelines/pl-orders/commands/sync/stop'), `HTTP ${failRun.status}; POSTs: ${after.map(c => c.path).join(', ')}`);
    await corehub.setMaintenance('pl-maint-b', false);

    // ---- sync event times out when Core Hub never calls back
    await corehub.post('/__sandbox/webhooks', { enabled: false });
    await corehub.setMaintenance('pl-orders', true);
    const slow = await api.createJob(jobSpec('pipeline_exit_maintenance', { name: 'chain timeout', pipeline_id: 'pl-orders', chained_events: [{ task_type: 'pipeline_start', pipeline_id: 'pl-orders', execution_mode: 'sync', webhook_timeout_seconds: 6 }] }));
    const mark3 = await ctx.mark();
    await api.runJob(slow.json?.id);
    await sleep(12000);
    const cs = (await api.get('chain status after timeout', `/api/jobs/${slow.json?.id}/chain-status`)).json;
    const started = await ctx.calls(mark3, { tag: 'chronos', only: /sync\/start/ });
    ctx.check('a sync event whose callback never arrives times out and reports the error', !!cs?.chain_error && /did not end within 6 s/.test(cs.chain_error) && started.length === 0, `chain_error=${cs?.chain_error}; start calls ${started.length}`);
    await corehub.post('/__sandbox/webhooks', { enabled: true });

    // ---- group_start / group_stop chained events: the internal /play and /pause routes ignore group_ids
    for (const p of ['pl-inventory']) for (const e of ents(p, 1, 2, 3, 4)) await setEntity(p, e, { active: false });
    const grp = await api.createJob(jobSpec('pipeline_stop', { name: 'chain with group start', pipeline_id: 'pl-orders', chained_events: [{ task_type: 'group_start', pipeline_id: 'pl-inventory', group_ids: ['grp-b'], execution_mode: 'async' }] }));
    const mark4 = await ctx.mark();
    await api.runJob(grp.json?.id);
    const g = await waitCalls(ctx, mark4, 'chronos', items => items.some(i => /pl-inventory\/commands\/sync\/start/.test(i.path)), { timeoutMs: 30000, only: /^POST/ });
    await sleep(1500);
    const inv = await pipelineState('pl-inventory');
    const activeAfter = inv.entities.filter(e => e.active).map(e => e.id);
    const groupEvidence = { chainedEvent: 'group_start pl-inventory grp-b', coreHubCalls: ctx.describe(g.items.filter(i => i.path.includes('pl-inventory'))), entitiesActiveAfter: activeAfter, expected: ents('pl-inventory', 3, 4) };
    ctx.check('a group_start chained event starts only the entities of that group', JSON.stringify([...activeAfter].sort()) === JSON.stringify(ents('pl-inventory', 3, 4)), `active after: ${activeAfter.join(', ') || 'none'}`, {
      finding: {
        id: 'group-chained-events-act-on-whole-pipeline',
        title: 'group_start / group_stop in chained events and trigger flows start or stop the whole pipeline',
        severity: 'defect',
        detail: 'Scheduled group jobs call start-group/stop-group per group, but chained events and trigger flows map GROUP_START/GROUP_STOP to the internal /play and /pause routes, which read only entity_ids. The group_ids in the payload are ignored, so every entity in the pipeline is started or stopped (PipelineManager.play_groups/pause_groups exist but no route calls them).',
        evidence: groupEvidence,
      },
      evidence: groupEvidence,
    });

    // ---- a sync event after a sync command runs once every entity of that step is done, whatever events Core Hub raises
    await Promise.all(['group', 'entity', 'pipeline'].map(kind => checkWaits(ctx, api, kind)));
  },
};
