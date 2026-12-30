"""Keeps what schedules, disables or deletes a job from crossing.

A job is in the database and in the scheduler. The job load and the requests that create or edit a job run on
the event loop. The requests that toggle or delete one, FIRE_ONCE and the end of a visualize refresh whose
visualization is gone run in worker threads. Each holds this lock while it changes a job in both places. Without
it, a job disabled or deleted in between is scheduled again and keeps firing.
What a run stores when it ends (last_run, next_run, missed_run_at) is not under the lock.
Never wait for the event loop or for Core Hub while holding it: the job load may be waiting for the lock on that
loop. Webhooks are registered and deleted outside it.
"""

import threading

job_changes = threading.RLock()
