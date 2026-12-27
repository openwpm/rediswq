# Changelog

## 0.2.0

The queue code as used in [OpenWPM](https://github.com/openwpm/OpenWPM).

### Breaking changes

- The license is the GNU GPL version 3, as for OpenWPM. Version 0.1 was MIT.
- `lease()` no longer has `block` and `timeout`. It returns `None` at once if no job
  is waiting, where it waited for one by default. Poll instead:

  ```python
  while not queue.empty():
      queue.check_expired_leases()
      job = queue.lease(lease_secs=60)
      if job is None:
          time.sleep(1)
          continue
  ```

- Jobs are `bytes`, not `str`. Do not pass `decode_responses=True`.
- `renew_lease()` returns `False` if another worker has the lease by now. It took the
  lease over.
- The leases have other names in Redis. Do not let workers of 0.1 and 0.2 share a
  queue.
- Python 3.11 and redis-py 6 are the oldest supported versions.
- Redis has to allow scripts (`EVALSHA` and `SCRIPT LOAD`).

### Fixes

- Two workers no longer get the same job: a job and its lease are taken in one step.
- `complete()` no longer removes the lease of a worker that gets the job in the same
  moment.
- `lease()` with a wrong `lease_secs`, such as `0.5`, no longer costs the job a retry.
- `empty()` no longer returns `True` while a job is put back into the queue.
- `complete()` after the lease expired also removes a job that waits in the queue
  again. It ran once more, and could exceed `max_retries`.

### Other changes

- Giving up a job after `max_retries` is logged as a warning.
- Threads can share a `RedisWQ`, but count as one worker: if a lease expires and another
  thread gets the job, `renew_lease()` returns `True` for both.
- The package has type annotations for its users (`py.typed`).
