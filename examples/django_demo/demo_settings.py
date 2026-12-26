import os
import secrets

SECRET_KEY = secrets.token_hex(32)
INSTALLED_APPS = ["pglater.django", "reports"]
DEFAULT_AUTO_FIELD = "django.db.models.BigAutoField"
USE_TZ = True
DATABASES = {
    "default": {},
    "reports": {
        "ENGINE": "django.db.backends.postgresql",
        "NAME": "pglater_test",
        "HOST": "127.0.0.1",
        "PORT": 55432,
        "USER": "postgres",
        "PASSWORD": os.environ["POSTGRES_PASSWORD"],
        "OPTIONS": {
            "hostaddr": "127.0.0.1",
            "options": "-csearch_path=" + os.environ["DEMO_SCHEMA"],
        },
    },
}
