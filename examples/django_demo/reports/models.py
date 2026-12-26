from __future__ import annotations

from django.db import models


class Report(models.Model):
    ready: models.BooleanField[bool, bool] = models.BooleanField(default=False)
