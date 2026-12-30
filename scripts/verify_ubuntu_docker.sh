#!/usr/bin/env bash
# 在独立容器验收当前源码，不执行 compose up，不挂载生产目录。
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
bash -n mediadb.sh
tag="$(bash mediadb.sh --version | awk '{print $2}')"
[[ "$tag" == v[0-9]* ]]
docker compose version
docker info --format '{{.OSType}}' | grep -qx linux
scratch="$(mktemp -d)"
trap 'rm -f -- "$scratch"/{.env,docker-compose.yml,docker-compose.prod.yml,app.id,test.id}; rmdir -- "$scratch"' EXIT
cp docker-compose.yml docker-compose.prod.yml "$scratch/"
: > "$scratch/.env"
(
    cd "$scratch"
    docker compose --env-file .env -f docker-compose.yml --profile green config --quiet
    docker compose --env-file .env -f docker-compose.yml -f docker-compose.prod.yml --profile green config --quiet
)

commit="$(git rev-parse HEAD 2>/dev/null || printf unknown)"
build=(docker build --build-arg "MEDIADB_RELEASE_TAG=$tag" --build-arg "MEDIADB_BUILD_COMMIT=$commit")
"${build[@]}" --target production --iidfile "$scratch/app.id" .
image="$(cat "$scratch/app.id")"
docker run --rm -i --network none "$image" python - "$tag" "$commit" <<'PY'
from pathlib import Path
from importlib.metadata import version
import sys, json
import app
import app.worker_main
from app.core.config import Settings
from app.main import app as api
from sqlalchemy import create_mock_engine
from app.db.models import Base

manifest = json.loads(Path("/app/build-manifest.json").read_text("utf-8"))
assert version("mediadb") == app.APP_VERSION == manifest["version"] == api.version == sys.argv[1][1:]
assert manifest["build_commit"] == sys.argv[2] and manifest["release_tag"] == sys.argv[1]
assert "site-packages" in app.__file__ and not Path("/app/backend").exists()
assert Path("/app/frontend/dist/index.html").is_file() and not Path("/app/.env").exists()
for role in ("api", "candidate", "scheduler", "worker"):
    cfg = Settings(_env_file=None, app_role=role, auto_migrate=False)
    assert cfg.effective_enable_workers == (role == "worker")
    assert cfg.effective_enable_scheduler == (role == "scheduler")
    assert not cfg.effective_auto_migrate
    assert [str(p) for p in (cfg.resolved_data_dir, cfg.posters_dir, cfg.logs_dir)] == ["/app/data", "/app/posters", "/app/logs"]
engine = create_mock_engine("postgresql+asyncpg://", lambda sql, *a, **k: sql.compile(dialect=engine.dialect))
Base.metadata.create_all(engine)
print("IMAGE_ROLES_POSTGRES_DDL_OK", app.APP_VERSION)
PY
"${build[@]}" --target regression --iidfile "$scratch/test.id" .
docker run --rm --network none "$(cat "$scratch/test.id")"
printf 'Ubuntu Docker isolated checks passed for %s\n' "$tag"
