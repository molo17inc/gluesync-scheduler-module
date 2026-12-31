"""What a job changes in the pipelines, to tell when a later action may have undone it."""

import json
import logging
from typing import FrozenSet, List, NamedTuple, Optional, Set

from sqlalchemy.orm import Session

from gluesync_scheduler.models.models import STATE_TASK_TYPES, ChainedJobEvent, ScheduledJob

logger = logging.getLogger(__name__)


class PipelineChange(NamedTuple):
    """A change of the state of a pipeline, or of the entities or groups named by ids."""
    pipeline_id: str
    level: str = "pipeline"
    ids: FrozenSet[str] = frozenset()

    def may_undo(self, other: "PipelineChange") -> bool:
        if self.pipeline_id != other.pipeline_id:
            return False
        # Only ids of the same level tell two targets apart: an entity may be in the group
        return self.level != other.level or not self.ids or not other.ids or bool(self.ids & other.ids)

    def covers(self, other: "PipelineChange") -> bool:
        """Whether this one surely changes all that the other one changes."""
        if self.pipeline_id != other.pipeline_id:
            return False
        return self.level == "pipeline" or (
            self.level == other.level and bool(other.ids) and other.ids <= self.ids)


# None stands for the changes of a job that could not be read: it may change anything
PipelineChanges = Optional[Set[PipelineChange]]


def _ids(stored: Optional[str]) -> FrozenSet[str]:
    try:
        return frozenset(str(each) for each in json.loads(stored or "[]") or ())
    except (TypeError, ValueError):
        return frozenset()  # not readable: the whole pipeline


def change_of(action) -> PipelineChange:
    """The change that a job or a chained event makes."""
    if action.task_type.name.startswith("ENTITY_"):
        return PipelineChange(action.pipeline_id, "entity", _ids(action.entity_ids))
    if "GROUP_" in action.task_type.name:
        return PipelineChange(action.pipeline_id, "group", _ids(action.group_ids))
    return PipelineChange(action.pipeline_id)


def _chained_events_of(db: Session, job_id: int) -> List[ChainedJobEvent]:
    return db.query(ChainedJobEvent).filter(ChainedJobEvent.parent_job_id == job_id).all()


def changes_of(db: Session, job_id: int) -> PipelineChanges:
    """What the job and its chained events change in the pipelines. Never raises."""
    try:
        job = db.get(ScheduledJob, job_id)
        if job is None:
            return set()
        return {change_of(action) for action in (job, *_chained_events_of(db, job_id))
                if action.task_type in STATE_TASK_TYPES and action.pipeline_id}
    except Exception:
        logger.exception("Could not read what job %s changes: it may change any pipeline", job_id)
        return None


def chained_events_change_pipelines(db: Session, job_id: int) -> bool:
    """Whether a chained event of the job changes the state of a pipeline. Never raises."""
    try:
        return any(event.task_type in STATE_TASK_TYPES for event in _chained_events_of(db, job_id))
    except Exception:
        logger.exception("Could not read the chained events of job %s: they may change a pipeline", job_id)
        return True


def may_be_undone(changes: PipelineChanges, changes_since: PipelineChanges) -> bool:
    """Whether the changes made since may have undone these ones."""
    if changes == set() or changes_since == set():
        return False
    if changes is None or changes_since is None:
        return True
    return any(since.may_undo(change) for change in changes for since in changes_since)
