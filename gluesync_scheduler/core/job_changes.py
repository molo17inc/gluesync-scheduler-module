"""Keeps the job load apart from the threads that disable, enable or delete a job.

A job is in the database and in the scheduler. The job load runs on the event loop while worker threads change
jobs: each holds this lock while it changes a job in both places. The requests that create or edit a job run on
the event loop like the load, so they never overlap it and do not take the lock: it does not keep them apart
from the threads.
Never wait for the event loop while holding it: the job load may be waiting for the lock on that loop.
"""

import threading

job_changes = threading.RLock()
