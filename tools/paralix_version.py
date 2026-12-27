"""CalVer metadata for checkouts, sdists and plain source copies."""

import os
from datetime import datetime, timezone


def dynamic_metadata(settings, project):
    from setuptools_scm import get_version

    # setuptools-scm prefers SCM metadata and the sdist's PKG-INFO over this date.
    epoch = os.environ.get("SOURCE_DATE_EPOCH")
    today = datetime.fromtimestamp(int(epoch), timezone.utc) if epoch else datetime.now(timezone.utc)
    version = get_version(
        dist_name=project["name"],
        version_scheme=settings["version_scheme"],
        tag_regex=r"^v(?P<version>\d{4}\.\d+\.\d+(?:\.\d+)?)$",
        fallback_version=f"{today.year}.{today.month}.{today.day}",
    )
    return {"version": version}
