# Django ASGI example

From a checkout or unpacked source distribution, install the Guard and the
example dependencies. Run one application worker on loopback.

```sh
python -m pip install . -r examples/django_asgi/requirements.txt
python -m uvicorn examples.django_asgi.app:app --host 127.0.0.1 --workers 1 --lifespan on
```

In another terminal, submit a JSON object containing a single integer `n`
from 0 through 2,000,000. The response contains the sum of squares of the
integers from 0 up to, excluding, `n`.

```sh
curl -X POST http://127.0.0.1:8000/compute \
  -H 'Content-Type: application/json' -d '{"n":4}'
# {"result": 14}
```

The example opens one standalone Guard during ASGI startup and drains it
on shutdown, on the event loop that serves Django. It reports lifecycle
failures as fixed ASGI messages, `Compute Guard startup failed` or
`Compute Guard shutdown failed`. The view bounds the JSON sent to the
worker. Django owns HTTP body reception and disconnect handling. Apply an
ingress body limit if adapting the example for a deployment that needs a
raw request size limit before Django buffers the body.

Overload, queue and response deadlines, and unavailability return HTTP 503
with a fixed `code` field. A Guard execution error returns HTTP 500 with
`compute_failed`. When Django cancels a disconnected request, the async
view lets the cancellation propagate. Running work keeps its Guard capacity
until the worker finishes or retirement is confirmed.

This example covers standalone HTTP on Django ASGI with one Uvicorn worker
and lifespan enabled. Django and Uvicorn are example dependencies. The
sample settings are for local use.
