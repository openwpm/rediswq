import logging
import uuid
from typing import Any

import redis

# Redis runs a script as one step. In two, another worker could find the job without
# a lease and put it back into the queue. But it does not undo what a script did before
# an error, so SETEX, which rejects a wrong number of seconds, is the first to write.
_LEASE = """
local job = redis.call("LINDEX", KEYS[1], -1)
if job then
    redis.call("SETEX", ARGV[1] .. job, ARGV[2], ARGV[3])
    redis.call("RPOPLPUSH", KEYS[1], KEYS[2])
end
return job
"""

_RENEW = """
if redis.call("GET", KEYS[1]) ~= ARGV[2] then
    return 0
end
-- Not EXPIRE, which would end the lease if there are 0 seconds or less
redis.call("SETEX", KEYS[1], ARGV[1], ARGV[2])
return 1
"""

# The queue can be long, so only look there if the job has been put back, which counts
# as a retry and is at its end
_COMPLETE = """
local retried = redis.call("HDEL", KEYS[3], ARGV[1]) == 1
if redis.call("LREM", KEYS[1], 0, ARGV[1]) == 0 and retried then
    redis.call("LREM", KEYS[2], -1, ARGV[1])
end
redis.call("DEL", KEYS[4])
"""


class RedisWQ:
    """Simple Finite Work Queue with Redis Backend

    This work queue is finite: as long as no more work is added
    after workers start, the workers can detect when the queue
    is completely empty.

    The items in the work queue are assumed to have unique values. They are
    bytes, so do not pass decode_responses=True.

    Threads can share this object, but count as one worker: if a lease expires and
    another thread gets the job, renew_lease() is True for both.

    From:
    https://kubernetes.io/docs/tasks/job/fine-parallel-processing-work-queue
    """

    def __init__(self, name: str, max_retries: int = 2, **redis_kwargs: Any) -> None:
        """Redis worker queue instance

        The default connection parameters are:
            * host='localhost'
            * port=6379
            * db=0

        Parameters
        ----------
        name : string
            A prefix that identified all of the objects associated with this
            worker queue. e.g., the main work queue is identified by `name`,
            and the processing queue is identified by `name`:processing.
        max_retries : int, optional
            Number of times to retry a job before removing it from the queue.
            If you don't wish to retry jobs, set the limit to 0.
        """
        # Any, as the types of redis-py allow neither bytes in lrem() nor chained commands
        self._db: Any = redis.Redis(**redis_kwargs)
        self._lease = self._db.register_script(_LEASE)
        self._renew = self._db.register_script(_RENEW)
        self._complete = self._db.register_script(_COMPLETE)
        # The session ID will uniquely identify this "worker".
        self._session = str(uuid.uuid4())
        # Work queue is implemented as two queues: main, and processing.
        # Work is initially in main, and moved to processing when a client
        # picks it up.
        self._main_q_key = name
        self._processing_q_key = name + ":processing"
        self._retry_hash_map_key = name + ":retries"
        # Encoded like the other keys
        encoder: Any = self._db.get_encoder()
        self._lease_key_prefix: bytes = encoder.encode(f"{name}:leased_by_session:")
        self._logger = logging.getLogger("rediswq")
        self._max_retries = max_retries

    def sessionID(self) -> str:
        """Return the ID for this session."""
        return self._session

    def empty(self) -> bool:
        """Return True if the queue is empty, including work being done,
        False otherwise.

        False does not necessarily mean that there is work available to work
        on right now,
        """
        # One command, or a job on its way from one list to the other is missed
        return self._db.exists(self._main_q_key, self._processing_q_key) == 0

    def _maybe_renew_job(self, job: bytes) -> None:
        """Transactionally move job from the processing to the work queue.

        A job will not be renewed if it appears that another worker is
        changing the processing queue or if the job has exceeded the
        maximum number of retries.
        """
        self._logger.debug(
            "Lease expired for job %r. Attempting to move from processing "
            "queue to work queue...[session %s]",
            job,
            self.sessionID(),
        )
        # A pipeline executes a set of commands as a transaction, but
        # does not support rollback in the event any individual
        # command fails.
        pipe = self._db.pipeline(transaction=True)

        # First, watch the processing queue and retry count hash map for
        # changes. The pipeline transaction won't execute if changes occur
        # after this point. This allows us to prevent duplicate updates from
        # different workers.
        pipe.watch(self._processing_q_key)
        pipe.watch(self._retry_hash_map_key)

        # Next, ensure that the job is still in the processing queue, and that
        # nobody has leased it before the watch started.
        # The processing queue is relatively small, so this shouldn't
        # be an expensive operation.
        if self._lease_exists(job) or job not in self._db.lrange(
            self._processing_q_key, 0, -1
        ):
            pipe.reset()
            self._logger.debug(
                "Job %r leased again or no longer in the processing queue, there "
                "is no need to renew...",
                job,
            )
            return

        # Next, check that we haven't exceeded the retry limit for this job
        # If we have, remove the job from the queue entirely and don't add it
        # back to the main work queue
        retry_count = self.get_retry_number(job)
        if retry_count + 1 > self._max_retries:
            self._logger.debug(
                "Job %r exceeded maximum retry count, attempting to remove "
                "from the processing queue. [session %s]",
                job,
                self.sessionID(),
            )
            pipe.multi()
            pipe = pipe.lrem(self._processing_q_key, 0, job).hdel(
                self._retry_hash_map_key, job
            )
            results = pipe.execute()
            if results:
                self._logger.warning(
                    "Giving up job %r, whose lease expired %d times. [session %s]",
                    job,
                    retry_count + 1,
                    self.sessionID(),
                )
            else:
                self._logger.debug(
                    "Removing job %r was interrupted due to a change by a "
                    "concurrent worker. [session %s]",
                    job,
                    self.sessionID(),
                )
            return

        # Finally, execute the transaction to move the expired job
        # back to the main queue and increment the retry counter by 1
        pipe.multi()
        pipe = (
            pipe.lrem(self._processing_q_key, 0, job)
            .rpush(self._main_q_key, job)
            .hincrby(self._retry_hash_map_key, job, 1)
        )
        results = pipe.execute()
        if results:
            self._logger.debug(
                "Job %r successfully moved from processing queue to "
                "work queue for retry attempt %d. [session %s]",
                job,
                retry_count + 1,
                self.sessionID(),
            )
        else:
            self._logger.debug(
                "Moving job %r was interrupted due to a change by a "
                "concurrent worker. [session %s]",
                job,
                self.sessionID(),
            )
        return

    def check_expired_leases(self) -> None:
        """Return to the work queue

        If the lease key is not present for an item (it expired)
        then move the item back to the main queue so others can work on
        it.
        """
        processing = self._db.lrange(self._processing_q_key, 0, -1)
        for job in processing:
            if not self._lease_exists(job):
                try:
                    self._maybe_renew_job(job)
                except redis.exceptions.WatchError:
                    self._logger.debug(
                        "Watched variable changed while trying to renew lease "
                        "for job %r. Skipping lease renew for now... "
                        "[session %s]",
                        job,
                        self.sessionID(),
                    )
                except Exception:
                    self._logger.error(
                        "Exception while renewing job %r. [session %s]",
                        job,
                        self.sessionID(),
                        exc_info=True,
                    )
        return

    def _lease_key(self, item: bytes) -> bytes:
        """The same as in _LEASE"""
        return self._lease_key_prefix + item

    def _lease_exists(self, item: bytes) -> bool:
        """True if a lease on 'item' exists."""
        return bool(self._db.exists(self._lease_key(item)))

    def lease(self, lease_secs: int = 60) -> bytes | None:
        """Begin working on an item the work queue.

        Lease the item for lease_secs.  After that time, other
        workers may consider this client to have crashed or stalled
        and pick up the item instead.

        Returns None if no item is available."""
        return self._lease(
            keys=[self._main_q_key, self._processing_q_key],
            args=[self._lease_key_prefix, lease_secs, self._session],
        )

    def renew_lease(self, job: bytes, lease_secs: int = 60) -> bool:
        """Checks if the item is currently leased by this client
        and if so renews that lease by `lease_secs`
        Return false if the lease was already expired, even if another
        client has leased the item since"""
        keys = [self._lease_key(job)]
        return bool(self._renew(keys=keys, args=[lease_secs, self._session]))

    def get_retry_number(self, job: bytes) -> int:
        """Return the number of retries for the given `job`.

        This returns 0 if the job has never been retried. We do not attempt
        to verify that the job is valid, is currently leased by the worker, etc
        The caller is responsible for ensuring that there is currently a
        lease on this job (thus ensuring the retry count reflects the current
        state).
        """
        return int(self._db.hget(self._retry_hash_map_key, job) or 0)

    def complete(self, job: bytes) -> None:
        """Complete working on the `job`.

        If the lease expired, the job may be waiting for another worker, or
        another worker may have leased it. It counts as completed all the
        same, and there is no indication of what happened.
        """
        keys: list[bytes | str] = [
            self._processing_q_key,
            self._main_q_key,
            self._retry_hash_map_key,
            self._lease_key(job),
        ]
        self._complete(keys=keys, args=[job])
