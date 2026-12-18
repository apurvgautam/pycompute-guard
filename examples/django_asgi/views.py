"""Validate one bounded workload and run it on the app-owned Guard."""

import json

from django.core.exceptions import RequestDataTooBig
from django.http import JsonResponse
from django.urls import path

from pycompute_guard.errors import (
    ComputeGuardError,
    OverloadedError,
    QueueTimeoutError,
    ResponseTimeoutError,
    UnavailableError,
)


def sum_squares(n: int) -> int:
    return sum(i * i for i in range(n))


async def compute(request):
    if request.method != "POST":
        return JsonResponse({"code": "method_not_allowed"}, status=405, headers={"Allow": "POST"})

    guard = request.scope["compute_guard"]
    if guard is None:
        return JsonResponse({"code": "unavailable"}, status=503)

    if request.content_type != "application/json":
        return JsonResponse({"code": "unsupported_media_type"}, status=415)
    try:
        body = request.body
    except RequestDataTooBig:
        return JsonResponse({"code": "body_too_large"}, status=413)
    if len(body) > 1024:
        return JsonResponse({"code": "body_too_large"}, status=413)
    try:
        fields = json.loads(body.decode("utf-8"), object_pairs_hook=tuple)
    except (UnicodeDecodeError, ValueError, RecursionError):
        return JsonResponse({"code": "invalid_input"}, status=400)
    if (
        type(fields) is not tuple
        or len(fields) != 1
        or fields[0][0] != "n"
        or type(fields[0][1]) is not int
        or not 0 <= fields[0][1] <= 2_000_000
    ):
        return JsonResponse({"code": "invalid_input"}, status=400)

    try:
        result = await guard.run(sum_squares, fields[0][1])
    except (OverloadedError, QueueTimeoutError, ResponseTimeoutError, UnavailableError) as error:
        return JsonResponse({"code": type(error).code}, status=503)
    except ComputeGuardError:
        return JsonResponse({"code": "compute_failed"}, status=500)
    return JsonResponse({"result": result})


urlpatterns = [path("compute", compute)]
