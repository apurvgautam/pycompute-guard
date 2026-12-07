# FastAPI integration

From a checkout or unpacked source distribution, install the optional adapter
and run the example with:

```sh
python -m pip install '.[fastapi]' uvicorn
python -m uvicorn examples.fastapi_app:app --workers 1
```

From another terminal, exercise the example:

```sh
curl -X POST http://127.0.0.1:8000/compute \
  -H 'Content-Type: application/json' -d '{"n":1000}'
# {"result":332833500}
curl http://127.0.0.1:8000/health
# {"status":"ok"}
```

The core package and CLI do not require FastAPI. Install the optional
`fastapi` extra before importing `pycompute_guard.fastapi`. Uvicorn is an
example server, not a runtime dependency of the library.

## Lifecycle

Create a single guard inside your application's existing lifespan context.
Enter the guard before resources that depend on it; exit those resources
before closing the guard. Independently acquired contexts may be nested
outside it. Preserve any existing lifespan state mapping you yield. For
example:

```python
from contextlib import asynccontextmanager

from fastapi import FastAPI
from pycompute_guard import ComputeGuard, GuardConfig
from pycompute_guard.fastapi import FastAPIAdapter

@asynccontextmanager
async def lifespan(app: FastAPI):
    async with ComputeGuard(GuardConfig(max_queue=2)) as guard:
        app.state.compute = FastAPIAdapter(guard)
        try:
            yield
        finally:
            del app.state.compute

app = FastAPI(lifespan=lifespan)
```

The adapter owns no lifecycle and registers no middleware or event hooks.
Migrate legacy startup/shutdown hooks to the explicit lifespan context, or
explicitly call the guard's start/close in existing hooks. Do not assume
legacy event hooks run alongside a new lifespan or mounted subapplications
automatically start their own guard. Startup failures unwind acquired
contexts. Shutdown drains work already accepted by the backend; this can
take indefinitely long if a worker hangs. Use an external supervisor for
process-level recovery.

A single application process owns each resource budget: multiple server
workers would each create an independent guard and independent allowance.
Use one Uvicorn worker per budget. The guard is not an OS resource limit;
CPU, native threads and memory require appropriate external limits. Use trusted,
finite synchronous CPU callables that do not create detached children or
recursively invoke the guard. The guard does not guarantee cleanup of detached
work. See the [MVP scope](design/07-mvp-release-scope.md) for the current
validation boundary and deferred certification.

## Calls and receive ownership

`adapter.run(fn, ...)` and `adapter.run_with(options, fn, ...)` translate
guard errors and never read the ASGI receive channel. They work without
proactive disconnect detection; coroutine cancellation still abandons
the caller's wait.

For ordinary non-streaming HTTP handlers, use
`adapter.run_after_body(request, fn, ...)` or
`adapter.run_after_body_with(request, options, fn, ...)` only **after
consuming the entire request body**, including the final ASGI body
message (even for GET or an empty body), and only if the adapter has
exclusive receive access until the call returns or raises. For example:

```python
from fastapi import Request
from pydantic import BaseModel, Field

class Input(BaseModel):
    n: int = Field(ge=0, le=2_000_000)

def sum_squares(n: int) -> int:
    return sum(i * i for i in range(n))

@app.post("/compute")
async def compute(payload: Input, request: Request):
    # FastAPI has already parsed the full JSON body. No concurrent
    # reader of receive is allowed during this call.
    adapter: FastAPIAdapter = request.app.state.compute
    return {"result": await adapter.run_after_body(request, sum_squares, payload.n)}
```

Set a raw payload-size limit at the application/server or upstream proxy
level; a Pydantic field range alone is not a body-size limit. Do not pass
request objects or other non-pickleable inputs to the worker. Callable,
arguments and result must satisfy the core serialization contract.

If your handler or middleware keeps reading receive (e.g. streaming
uploads or streaming responses), use plain run instead. Do not use the
after-body methods for proactive WebSocket disconnect detection. An
unexpected body message after ownership transfer is explicit misuse and
stops the watcher with a generic HTTP 500. No body data are silently
buffered or drained by the adapter.

Disconnect detection is best effort. A received disconnect abandons the
caller wait; queued work can be withdrawn if the scheduler has not
handed it off yet. A disconnect can race with assignment, submission
or result delivery. Already submitted computation retains its slot
until retirement even when the client is gone. No 499 response is
invented, and no work is automatically retried.

## Error responses

The default FastAPI HTTPException format is:

```json
{"detail":{"code":"overloaded","message":"Compute capacity unavailable"}}
```

- Full capacity, queue timeout, response timeout and unavailability use
  HTTP 503 with distinct stable codes: `overloaded`, `queue_timeout`,
  `response_timeout`, `unavailable`.
- Internal failures (including invalid configuration/callable/lifecycle,
  submission, serialization, worker and shutdown failures) use HTTP
  500 with stable error codes and generic messages. No worker exception
  or argument data is exposed. If your application needs specific
  domain error handling, use the core directly and explicitly translate
  known worker exceptions.
- The optional `retry_after_seconds` constructor parameter must be a
  genuine integer between 1 and 86,400 inclusive. By default the header
  is omitted. Configure it only with evidence of a likely overload
  recovery interval; it is included only for overload and queue timeout,
  never response timeout, unavailable, or internal errors.

Queue and response timeouts start at accepted admission, not HTTP
arrival. A response timeout is a soft wait deadline: computation may
continue and may already have produced side effects. Neither timeout nor
disconnect implies it is safe to resubmit a non-idempotent operation.
