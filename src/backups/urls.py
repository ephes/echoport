from django.urls import path

from . import views

app_name = "backups"

urlpatterns = [
    path("", views.dashboard, name="dashboard"),
    path("targets/<int:target_id>/", views.target_detail, name="target_detail"),
    path("runs/<int:run_id>/", views.run_detail, name="run_detail"),
    path(
        "targets/<int:target_id>/backup/",
        views.trigger_backup,
        name="trigger_backup",
    ),
    path(
        "targets/<int:target_id>/status/",
        views.backup_status,
        name="backup_status",
    ),
    path("runs/<int:run_id>/status/", views.run_status, name="run_status"),
    # Restore endpoints
    path(
        "runs/<int:run_id>/restore/",
        views.trigger_restore,
        name="trigger_restore",
    ),
    path(
        "restores/<int:restore_id>/",
        views.restore_detail,
        name="restore_detail",
    ),
    path(
        "restores/<int:restore_id>/status/",
        views.restore_status,
        name="restore_status",
    ),
    # Health endpoint for monitoring (public, no auth)
    path("api/health/", views.health_status, name="health_status"),
]
