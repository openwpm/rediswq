"""Workers whose Redis commands interleave, and which die between two"""

import contextlib
import re
from collections.abc import Callable
from itertools import product
from threading import Lock, Thread
from typing import Any

import pytest
import redis
from hypothesis import HealthCheck, note, settings
from hypothesis import strategies as st
from hypothesis.stateful import (
    RuleBasedStateMachine,
    initialize,
    rule,
    run_state_machine_as_test,
)

from rediswq import RedisWQ

TIMEOUT = 30
# Seconds, far enough apart that the duration of the test does not matter
LEASED, RENEWED = 10_000, 20_000


class Died(BaseException):
    """Not an Exception, as RedisWQ catches those"""


class Worker:
    """Runs one operation at a time, in a thread that stops before every command"""

    def __init__(self, n: int, port: int, max_retries: int) -> None:
        worker = self
        self.n = n

        class Connection(redis.Connection):
            def send_packed_command(
                self, command: Any, check_health: Any = True
            ) -> None:
                worker._before(command)
                redis.Connection.send_packed_command(self, command, check_health)

        self._thread: Thread | None = None
        self._dead = False
        self._go, self._stopped = Lock(), Lock()
        self._go.acquire()
        self._stopped.acquire()
        self._pool = redis.ConnectionPool(connection_class=Connection, port=port)
        self.queue = RedisWQ("queue", max_retries, connection_pool=self._pool)
        self.session = self.queue.sessionID().encode()
        self.jobs: list[bytes] = []  # Got from lease() and did not complete
        self.operation = ""
        self.job = b""
        self.next_command = ""
        self.result: Any = None
        self.moved: bytes | None = None  # Job that the operation took from the queue

    def __repr__(self) -> str:
        return f"Worker {self.n}"

    @property
    def busy(self) -> bool:
        return self._thread is not None

    def _before(self, command: Any) -> None:
        sent = command if isinstance(command, bytes) else b"".join(command)
        names = re.findall(rb"\*\d+\r\n\$\d+\r\n(\w+)", sent)
        if names[0] in (b"HELLO", b"CLIENT"):  # A new connection
            return
        if self._thread and not self._dead:
            self.next_command = b" ".join(names).decode()
            self._stopped.release()
            assert self._go.acquire(timeout=TIMEOUT)
        if self._dead:
            # Without a thread, it is redis-py that cleans up, and expects this error
            raise Died if self._thread else redis.ConnectionError

    def _wait(self) -> None:
        assert self._stopped.acquire(timeout=TIMEOUT)
        if isinstance(self.result, BaseException) and not self._dead:
            raise self.result

    def start(self, operation: str, job: bytes, function: Callable[[], Any]) -> None:
        def run() -> None:
            try:
                self.result = function()
            except BaseException as error:
                self.result = error
            self._thread = None
            self._stopped.release()

        self.operation, self.job = operation, job
        self.result = self.moved = None
        self._thread = Thread(target=run, daemon=True)
        self._thread.start()
        self._wait()

    def send_command(self) -> None:
        self._go.release()
        self._wait()

    def die(self) -> None:
        self._dead = True
        if self.busy:
            self.send_command()
        self._pool.disconnect()


def rejected(function: Callable[..., Any], *args: Any) -> None:
    """Redis allows no lease of 0 seconds, but only says so when it gets to it"""
    with contextlib.suppress(redis.ResponseError):
        assert not function(*args)


ALL = 99


class Simulation:
    """Compares the queue with a model after every command"""

    def __init__(
        self,
        db: Any,
        port: int,
        jobs: int,
        max_retries: int,
        log: Callable[[str], None] = print,
    ) -> None:
        self.db, self.port, self.max_retries, self.log = db, port, max_retries, log
        self.workers = [Worker(n, port, max_retries) for n in range(3)]
        self.jobs = [b"%d" % i for i in range(jobs)]
        self.place = dict.fromkeys(self.jobs, "main")
        self.retries = dict.fromkeys(self.jobs, 0)
        self.leases: dict[bytes, tuple[bytes, int]] = {}
        db.flushdb()
        db.rpush("queue", *self.jobs)

    def close(self) -> None:
        for worker in self.workers:
            worker.die()

    def die(self, worker: Worker) -> None:
        self.log(f"{worker} dies")
        worker.die()
        self.workers[worker.n] = Worker(worker.n, self.port, self.max_retries)

    def expire(self, job: bytes) -> None:
        self.log(f"The lease of {job!r} expires")
        assert self.db.delete(self.workers[0].queue._lease_key(job)) == 1
        del self.leases[job]

    def run(
        self, worker: Worker, operation: str, job: bytes = b"", count: int = ALL
    ) -> None:
        queue = worker.queue
        function: Callable[[], Any] = {
            "lease": lambda: queue.lease(LEASED),
            "check_expired_leases": queue.check_expired_leases,
            "empty": queue.empty,
            "complete": lambda: queue.complete(job),
            "renew_lease": lambda: queue.renew_lease(job, RENEWED),
            "rejected lease": lambda: rejected(queue.lease, 0),
            "rejected renewal": lambda: rejected(queue.renew_lease, job, 0),
        }[operation]
        worker.start(operation, job, function)
        if not worker.busy:  # It sent no command
            self.compare(worker)
        self.go_on(worker, count)

    def go_on(self, worker: Worker, count: int = ALL) -> None:
        while worker.busy and count:
            count -= 1
            call = f"{worker.operation}({worker.job.decode()})"
            self.log(f"{worker}, {call}: {worker.next_command}")
            worker.send_command()
            if not worker.busy:
                self.log(f"{worker}, {call} returned {worker.result!r}")
            self.compare(worker)

    def compare(self, worker: Worker) -> None:
        pipe = self.db.pipeline(transaction=False)
        pipe.lrange("queue", 0, -1).lrange("queue:processing", 0, -1)
        pipe.hgetall("queue:retries")
        for job in self.jobs:
            key = worker.queue._lease_key(job)
            pipe.get(key).ttl(key)
        main, processing, retries, *leases = pipe.execute()

        was_empty = "main" not in self.place.values()
        for job in self.jobs:
            places = ["main"] * main.count(job)
            places += ["processing"] * processing.count(job)
            assert len(places) <= 1, f"{job!r} is in the queue twice"
            self.move(job, places[0] if places else "gone", worker)

        if not worker.busy:
            self.check_result(worker, was_empty)

        found = zip(leases[::2], leases[1::2], strict=True)
        for job, (session, seconds) in zip(self.jobs, found, strict=True):
            lease = (session, round(seconds, -4)) if session else None
            assert lease == self.leases.get(job)
            if self.place[job] == "gone":
                assert job not in retries
            else:
                assert int(retries.get(job, 0)) == self.retries[job]

    def move(self, job: bytes, new: str, worker: Worker) -> None:
        old, self.place[job] = self.place[job], new
        if old == new:
            return
        if (old, new) == ("main", "processing"):
            assert worker.operation == "lease" and worker.moved is None
            worker.moved = job
        elif worker.operation == "complete" and job == worker.job:
            assert old != "gone" and new == "gone"
            self.leases.pop(job, None)
        else:
            assert old == "processing", f"{job!r} went from {old} to {new}"
            assert worker.operation == "check_expired_leases"
            assert job not in self.leases, f"{job!r} is leased, but now {new}"
            expected = "main" if self.retries[job] < self.max_retries else "gone"
            assert new == expected, f"{self.retries[job]} retries, but now {new}"
            self.retries[job] += 1

    def check_result(self, worker: Worker, was_empty: bool) -> None:
        job, result = worker.job, worker.result
        if worker.operation == "lease":
            assert result == worker.moved
            if result is None:
                assert was_empty
            else:
                assert result not in self.leases, f"{result!r} is leased twice"
                self.leases[result] = (worker.session, LEASED)
                worker.jobs.append(result)
        elif worker.operation == "renew_lease":
            session, _ = self.leases.get(job, (None, 0))
            assert result == (session == worker.session)
            if result:
                self.leases[job] = (worker.session, RENEWED)
        elif worker.operation == "complete":
            worker.jobs.remove(job)
            assert self.place[job] == "gone"
        elif worker.operation == "empty":
            assert result == all(place == "gone" for place in self.place.values())

    def finish(self) -> None:
        """Whatever happened, one more worker can do all that is left"""
        for worker in self.workers:
            self.go_on(worker)
        queue = RedisWQ(
            "queue", self.max_retries, connection_pool=self.db.connection_pool
        )
        for job in list(self.leases):
            self.expire(job)
        left = {job for job, place in self.place.items() if place != "gone"}
        # A job that is not put back is given up
        left -= {
            job
            for job in left
            if self.place[job] == "processing" and self.retries[job] == self.max_retries
        }
        queue.check_expired_leases()
        for _ in range(len(left)):
            leased = queue.lease()
            assert leased in left
            left.remove(leased)
            queue.complete(leased)
        assert queue.empty()
        assert self.db.keys() == []


# How many commands to send before others get their turn. check_expired_leases() sends
# up to 8 for a job.
commands = st.sampled_from([ALL, ALL, ALL, 1, 2, 3, 4, 5, 6, 7])


class Workers(RuleBasedStateMachine):
    port: int
    db: Any
    simulation: Simulation | None = None

    @initialize(jobs=st.sampled_from([1, 1, 2]), max_retries=st.integers(0, 2))
    def fill(self, jobs: int, max_retries: int) -> None:
        self.simulation = Simulation(self.db, self.port, jobs, max_retries, note)
        self.failed = False

    def teardown(self) -> None:
        if self.simulation:
            try:
                if not self.failed:
                    self.simulation.finish()
            finally:
                self.simulation.close()

    @rule(data=st.data())
    def act(self, data: st.DataObject) -> None:
        s = self.simulation
        assert s
        waiting = "main" in s.place.values()
        expired = any(
            place == "processing" and job not in s.leases
            for job, place in s.place.items()
        )
        actions: list[tuple[str, Worker, bytes]] = []
        for worker in s.workers:
            if worker.busy:
                actions += [("resume", worker, b"")] * 3 + [("die", worker, b"")]
                continue
            # More often if there is something to do
            actions += [("lease", worker, b"")] * (4 if waiting else 1)
            actions += [("check_expired_leases", worker, b"")] * (4 if expired else 1)
            actions += [("empty", worker, b""), ("rejected lease", worker, b"")]
            for job in worker.jobs:
                actions += [("renew_lease", worker, job), ("complete", worker, job)]
                actions += [("rejected renewal", worker, job)]
        actions += [("expire", s.workers[0], job) for job in s.leases] * 2
        action, worker, job = data.draw(st.sampled_from(actions))
        self.failed = True
        if action == "expire":
            s.expire(job)
        elif action == "die":
            s.die(worker)
        elif action == "resume":
            s.go_on(worker, data.draw(commands))
        else:
            s.run(worker, action, job, data.draw(commands))
        self.failed = False


@pytest.fixture
def db(port: int) -> Any:
    # Redis has the scripts from here on, so that all runs send the same commands
    queue = RedisWQ("other", port=port)
    queue.lease()
    queue.renew_lease(b"")
    queue.complete(b"")
    return redis.Redis(port=port)


def test_any_order(port: int, db: Any) -> None:
    run_state_machine_as_test(
        type("WorkersOfThisServer", (Workers,), {"port": port, "db": db}),
        settings=settings(
            stateful_step_count=20,
            deadline=None,
            suppress_health_check=[HealthCheck.too_slow],
        ),
    )


CHANGES = ["lease", "check_expired_leases", "renew_lease", "complete"]
OPERATIONS = [*CHANGES, "empty", "rejected lease", "rejected renewal"]
# What the workers 0 and 1 did before. With one retry, a job that expires is put back
# the first time and given up the second time.
BEFORE = {
    "new": "",
    "leased": "0 lease",
    "leased by other": "1 lease",
    "expired": "0 lease, expire",
    "expired at other": "1 lease, expire",
    "put back": "0 lease, expire, 0 check_expired_leases",
    "put back from other": "1 lease, expire, 1 check_expired_leases",
}
BEFORE["leased again"] = BEFORE["put back from other"] + ", 0 lease"
BEFORE["leased again by other"] = BEFORE["put back"] + ", 1 lease"
BEFORE["expired again"] = BEFORE["leased again"] + ", expire"
# What worker 1 does while worker 0 is interrupted
MEANWHILE = [
    actions for n in (1, 2) for actions in product(["expire", *CHANGES], repeat=n)
]
# Another retry in between. All that is possible in three would take too long.
MEANWHILE.append(("check_expired_leases", "lease", "expire"))


@pytest.mark.parametrize("operation", OPERATIONS)
@pytest.mark.parametrize("before", BEFORE)
def test_one_interruption(port: int, db: Any, before: str, operation: str) -> None:
    """What another worker can do in two operations, between any two commands"""
    for count in range(1, ALL):
        for meanwhile in MEANWHILE:
            s = Simulation(db, port, jobs=1, max_retries=1)
            worker, other = s.workers[:2]
            s.log(f"--- {before}, then {meanwhile} after {count} commands")
            try:
                for action in filter(None, BEFORE[before].split(", ")):
                    n, _, name = action.rpartition(" ")
                    assert do(s, s.workers[int(n or 0)], name)
                if not do(s, worker, operation, count) or not worker.busy:
                    return
                if all(do(s, other, action) for action in meanwhile):
                    s.finish()
            finally:
                s.close()


def do(s: Simulation, worker: Worker, action: str, count: int = ALL) -> bool:
    """False if it is not possible"""
    (job,) = s.jobs
    if action == "expire":
        if job not in s.leases:
            return False
        s.expire(job)
    elif action in ("renew_lease", "complete", "rejected renewal") and (
        job not in worker.jobs
    ):
        return False
    else:
        s.run(worker, action, job, count)
    return True
