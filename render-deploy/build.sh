#!/usr/bin/env bash
set -euo pipefail
python -m pip install -r render-deploy/requirements.txt
python render-deploy/fetch_snapshot.py
