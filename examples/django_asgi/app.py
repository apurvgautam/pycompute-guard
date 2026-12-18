"""Run with one Uvicorn worker and ASGI lifespan enabled."""

import os

from django.core.asgi import get_asgi_application

from pycompute_guard import ComputeGuard, GuardConfig


class ExampleApplication:
    def __init__(self, django_app, config: GuardConfig):
        self.django_app = django_app
        self.config = config
        self.guard: ComputeGuard | None = None

    async def __call__(self, scope, receive, send):
        if scope["type"] == "lifespan":
            await self.lifespan(receive, send)
        else:
            await self.django_app({**scope, "compute_guard": self.guard}, receive, send)

    async def lifespan(self, receive, send):
        phase = "startup"
        try:
            if (await receive())["type"] != "lifespan.startup":
                raise ValueError("Expected ASGI startup")
            async with ComputeGuard(self.config) as guard:
                self.guard = guard
                try:
                    await send({"type": "lifespan.startup.complete"})
                    phase = "shutdown"
                    if (await receive())["type"] != "lifespan.shutdown":
                        raise ValueError("Expected ASGI shutdown")
                finally:
                    self.guard = None
        except Exception:
            await send({"type": f"lifespan.{phase}.failed", "message": f"Compute Guard {phase} failed"})
        else:
            await send({"type": "lifespan.shutdown.complete"})


os.environ.setdefault("DJANGO_SETTINGS_MODULE", "examples.django_asgi.settings")
app = ExampleApplication(
    get_asgi_application(),
    GuardConfig(max_workers=1, max_queue=2, queue_timeout=0.25, response_timeout=3.0),
)
