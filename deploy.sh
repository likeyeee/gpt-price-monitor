#!/bin/sh
set -eu

PROJECT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
cd "$PROJECT_DIR"

fail() {
  printf '错误：%s\n' "$1" >&2
  exit 1
}

command -v docker >/dev/null 2>&1 || fail "未找到 Docker，请先安装 Docker Desktop 或 Docker Engine。"
docker compose version >/dev/null 2>&1 || fail "当前 Docker 未提供 Compose 插件。"
docker info >/dev/null 2>&1 || fail "Docker 服务未运行，请先启动 Docker。"

random_hex() {
  bytes=$1
  if command -v openssl >/dev/null 2>&1; then
    openssl rand -hex "$bytes"
  else
    od -An -N "$bytes" -tx1 /dev/urandom | tr -d ' \n'
  fi
}

replace_env() {
  key=$1
  value=$2
  temporary=".env.tmp.$$"
  awk -v key="$key" -v value="$value" '
    BEGIN { found=0 }
    $0 ~ "^" key "=" { print key "=" value; found=1; next }
    { print }
    END { if (!found) print key "=" value }
  ' .env > "$temporary"
  mv "$temporary" .env
}

if [ ! -f .env ]; then
  cp .env.example .env
  replace_env MYSQL_ROOT_PASSWORD "$(random_hex 24)"
  replace_env GPT_MYSQL_PASSWORD "$(random_hex 24)"
  replace_env GPT_REDIS_PASSWORD "$(random_hex 24)"
  replace_env GPT_WEB_SESSION_SECRET "$(random_hex 32)"
  chmod 600 .env 2>/dev/null || true
  printf '已生成本机专用 .env 和随机凭据。\n'
fi

docker compose --env-file .env config --quiet
docker compose --env-file .env up -d --build --remove-orphans

web_id=$(docker compose --env-file .env ps -q web)
attempt=0
while [ "$attempt" -lt 60 ]; do
  status=$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$web_id" 2>/dev/null || true)
  [ "$status" = "healthy" ] && break
  [ "$status" = "unhealthy" ] && fail "Web 容器健康检查失败，请运行 docker compose logs web。"
  attempt=$((attempt + 1))
  sleep 2
done

[ "${status:-}" = "healthy" ] || fail "等待 Web 服务就绪超时，请运行 docker compose ps。"
port=$(sed -n 's/^GPT_WEB_PORT=//p' .env | tail -n 1)
port=${port:-8898}
printf '\n部署完成：http://127.0.0.1:%s\n' "$port"
printf '查看状态：docker compose ps\n查看日志：docker compose logs -f\n'
