"""Keeps what changes a job from crossing: the job load, the requests that save, toggle or delete it, its own runs.

A job is in the database and in the scheduler. The job load and the requests that create or edit a job run on
the event loop, the other changes in worker threads: each holds this lock while it changes a job in both places,
and reads under it what the change depends on. Without it, a job disabled or deleted in between is scheduled again
and keeps firing.
Never wait for the event loop or for Core Hub while holding it: the job load may be waiting for the lock on that
loop. Webhooks are registered and deleted outside it.
"""

import threading

job_changes = threading.RLock()
