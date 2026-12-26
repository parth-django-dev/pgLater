from pglater import scheduler

from .models import Report


@scheduler.job("build_report")
def build_report(report_id: int) -> None:
    Report.objects.using("reports").filter(pk=report_id).update(ready=True)
