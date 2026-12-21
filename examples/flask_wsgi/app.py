"""Synchronous HTTP view and importable worker for the Flask example."""

import json
from typing import TYPE_CHECKING

from flask import Flask, request
from werkzeug.exceptions import BadRequest, RequestEntityTooLarge

from pycompute_guard.errors import (
    ComputeGuardError,
    OverloadedError,
    QueueTimeoutError,
    ResponseTimeoutError,
    UnavailableError,
)

if TYPE_CHECKING:
    from .server import GuardOwner

MAX_BODY_SIZE = 1024


def sum_squares(n: int) -> int:
    return sum(i * i for i in range(n))


def create_app(owner: "GuardOwner | None" = None) -> Flask:
    app = Flask(__name__)
    app.config["MAX_CONTENT_LENGTH"] = MAX_BODY_SIZE

    @app.post("/compute")
    def compute():
        disconnected = request.environ.get("waitress.client_disconnected")
        if owner is None or not callable(disconnected):
            return {"code": "unavailable"}, 503
        if request.mimetype != "application/json":
            return {"code": "unsupported_media_type"}, 415
        try:
            body = request.get_data(cache=False)
        except RequestEntityTooLarge:
            return {"code": "body_too_large"}, 413
        except BadRequest:
            return {"code": "invalid_input"}, 400
        if len(body) > MAX_BODY_SIZE:
            return {"code": "body_too_large"}, 413
        try:
            fields = json.loads(body.decode("utf-8"), object_pairs_hook=tuple)
        except (UnicodeDecodeError, ValueError, RecursionError):
            return {"code": "invalid_input"}, 400
        if (
            type(fields) is not tuple
            or len(fields) != 1
            or fields[0][0] != "n"
            or type(fields[0][1]) is not int
            or not 0 <= fields[0][1] <= 2_000_000
        ):
            return {"code": "invalid_input"}, 400

        try:
            result = owner.run(sum_squares, fields[0][1], disconnected)
        except (OverloadedError, QueueTimeoutError, ResponseTimeoutError, UnavailableError) as error:
            return {"code": type(error).code}, 503
        except ComputeGuardError:
            return {"code": "compute_failed"}, 500
        return {"result": result}

    return app
