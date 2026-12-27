# RedisWQ

[![CI](https://github.com/openwpm/rediswq/actions/workflows/ci.yml/badge.svg)](https://github.com/openwpm/rediswq/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/rediswq)](https://pypi.org/project/rediswq/)

A work queue in Redis for a fixed set of jobs and any number of workers. A worker
leases a job. If it dies, the lease expires and another worker gets the job.

Fill the queue once:

```python
import redis

redis.Redis(host="localhost").rpush("jobs", b"1", b"2", b"3")  # Unique values
```

Then start any number of workers:

```python
import time

from rediswq import RedisWQ

queue = RedisWQ("jobs", max_retries=2, host="localhost")
while not queue.empty():
    queue.check_expired_leases()
    job = queue.lease(lease_secs=60)
    if job is None:  # Other workers have the rest
        time.sleep(1)
        continue
    ...  # Call queue.renew_lease(job) in time if this can take longer
    queue.complete(job)
```

- Jobs are `bytes`. Do not queue a value again while workers run: a late `complete()`
  could remove it.
- `lease()` does not wait for a job.
- If the answer to `lease()` is lost, redis-py asks again. The job of the first answer
  then waits until its lease expires.
- A job is started at most `max_retries` + 1 times. If its last lease expires too, it is
  dropped for good, with a warning in the log, even if its worker is only slow.
- If `renew_lease()` returns `False`, the lease has expired, and another worker may have
  the job.
- `complete()` also counts after the lease expired: nobody gets the job again, and a
  worker that has it by now loses its lease.
- Redis Cluster is not supported.
- It logs to `logging.getLogger("rediswq")`.

## Development

The tests start their own `redis-server`, which has to be installed.

```
uv run pytest
uv run pytest -k any_order --hypothesis-profile=nightly  # Minutes, new examples
uv run mypy
uv run ruff check
uv run ruff format
```

To release, set `version` in `pyproject.toml`, complete `CHANGELOG.md` and publish a
GitHub release with the tag `v<version>`.

## Origin

Based on the `rediswq.py` of the Kubernetes tutorial
[Fine Parallel Processing Using a Work Queue](https://kubernetes.io/docs/tasks/job/fine-parallel-processing-work-queue/),
and developed further in [OpenWPM](https://github.com/openwpm/OpenWPM).

## License

GNU GPL version 3, see [LICENSE.txt](LICENSE.txt) and [NOTICE.txt](NOTICE.txt).
