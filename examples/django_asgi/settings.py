"""Settings for the loopback Django ASGI example."""

SECRET_KEY = "local-example-only"
DEBUG = False
ALLOWED_HOSTS = ["localhost", "127.0.0.1"]
ROOT_URLCONF = "examples.django_asgi.views"
DATA_UPLOAD_MAX_MEMORY_SIZE = 1024
