"""Keeps what schedules, disables or deletes a job from crossing.

A job is in the database and in the scheduler. The job load and the requests that create or edit a job run on
the event loop. The requests that toggle or delete one, FIRE_ONCE and the end of a visualize refresh whose
visualization is gone run in worker threads. Each holds this lock while it changes a job in both places. Without
it, a job disabled or deleted in between is scheduled again and keeps firing.
A run holds it too while it copies its next fire from the scheduler to next_run, which would otherwise undo a
reschedule in between, and while it stores its outcome: that can set missed_run_at, to a miss that the job load has not
planned yet or to note that the run is to be sent again, which a reschedule or the job load that has read the job
before would not clear. Its last_run is when it started, before any fire of a schedule saved during the run, so it
never hides a miss of that schedule. The job runner is another process and does not hold it: it stores last_run and its
outcome, never missed_run_at. The replay of a missed run holds the lock while it looks for the runs it undoes, and the
end of the catch-up while it clears what is settled. So do the note that a run has begun and the look for the runs
that were killed, which would otherwise take a run that begins at that moment for one of them.
Never wait for the event loop or for Core Hub while holding it: the job load may be waiting for the lock on that
loop. Webhooks are registered and deleted outside it.
"""

import threading

job_changes = threading.RLock()

# Set while no missed run waits for its replay: from the end of the catch-up on. Until then a next_run in the past may
# be the only evidence of a miss; later it is the fire of a job that waits for a free thread
catch_up_ended = threading.Event()
