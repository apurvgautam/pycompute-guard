# Flask WSGI example

From a checkout or unpacked source distribution, install the Guard and the
example dependencies. Run the launcher from the same directory.

```sh
python -m pip install . -r examples/flask_wsgi/requirements.txt
python -m examples.flask_wsgi.server
```

In another terminal, send a JSON object with a single integer `n` from 0
through 2,000,000. The response contains the sum of squares of the integers
from 0 up to, excluding, `n`.

```sh
curl -X POST http://127.0.0.1:8000/compute \
  -H 'Content-Type: application/json' -d '{"n":4}'
# {"result":14}
```

The launcher binds one IPv4 loopback listener, starts four Waitress request
threads, and owns one Guard with one spawned compute worker and one waiting
slot. The Flask view submits to the Guard's dedicated event loop. Waitress
rejects a `Content-Length` of 1,024 bytes or more. Flask also enforces a 1 KiB
body limit. Waitress owns listener-level HTTP errors and request scheduling.
Flask returns a fixed JSON `code` for invalid input and returns HTTP 500 with
`compute_failed` for Guard execution errors.

The view returns HTTP 503 with `overloaded`, `unavailable`, `queue_timeout`,
or `response_timeout`. The Guard uses a 0.25 second queue deadline and a
3 second response deadline. The bridge also limits its own wait to 5 seconds
and uses `response_timeout` if that deadline expires. The view requires the
launcher and Waitress's disconnect hook. It checks the hook before submitting
and during the wait. A peer close observed by this direct listener cancels
the caller. A cancelled queued caller frees its waiting slot. Running work
holds the active slot until the Guard observes backend completion.

Use Ctrl+C to stop the launcher. It stops accepting compute submissions,
settles request waiters, and shuts down the listener, request threads, and
Guard. On POSIX, the terminal can also deliver the interrupt to the spawned
worker and interrupt its computation. Exchanges still open during shutdown
may close without a response. Exit status 0 confirms that the worker and
serving threads retired. Exit status 1 indicates a startup or shutdown
failure.

This example covers direct HTTP to the pinned Waitress listener in one Flask
application process. Its launcher uses the pinned Waitress event loop and
request dispatcher to coordinate shutdown. Flask and Waitress are installed
from the example requirements.
