"""Gunicorn settings, shared by every way the app is started
(Dockerfile / Fly.io, Procfile, render.yaml).

Keep workers = 1. The app holds its caches in process memory and
create_app() starts the APScheduler jobs (news / GDELT refresh, cache
warm-ups) inside the process. A second worker would run every job
twice, keep a second ~600 MB copy of the model caches (this OOM'd the
2 GB instance in April, see PR #50), and serve from its own cache.
Concurrency comes from threads instead: requests are mostly cache
lookups and outbound API calls, which threads handle well.
"""
import os

bind = f"0.0.0.0:{os.environ.get('PORT', '5000')}"
workers = 1
threads = 8
timeout = 300
