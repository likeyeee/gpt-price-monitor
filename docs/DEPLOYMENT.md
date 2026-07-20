# 部署与迁移

## 支持环境

- Windows 10/11 + Docker Desktop + PowerShell 5.1+
- macOS + Docker Desktop
- Linux x86_64/arm64 + Docker Engine + Compose 插件
- 建议至少 2 核 CPU、4 GB 内存和 20 GB 可用磁盘

## 本地部署

运行根目录的 `deploy.sh` 或 `deploy.ps1`。脚本不会覆盖已有 `.env`，重复运行可安全地完成升级和重建。

如果端口 8898 已被占用，先在 `.env` 中调整：

```dotenv
GPT_WEB_PORT=18898
```

## 服务器部署

建议将 Web 端口只开放给反向代理：

```dotenv
GPT_WEB_BIND=127.0.0.1
GPT_WEB_PORT=8898
GPT_WEB_COOKIE_SECURE=1
```

反向代理必须透传 `Host` 与 `X-Forwarded-Proto`。若使用 `/gpt` 子路径，配置：

```dotenv
GPT_WEB_COOKIE_PATH=/gpt
```

同时将 `/gpt/` 去前缀转发到 `http://127.0.0.1:8898/`。Web API 使用同源会话验证，不要单独暴露 `/api/`。

## 从现有 MySQL 迁移

先在旧环境生成一致性备份，再复制到新主机。不要将备份提交到 Git。

停止新环境写入组件：

```bash
docker compose stop scheduler sentinel web
```

将 `backup.sql` 导入 Compose MySQL：

```bash
docker compose exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot "$MYSQL_DATABASE"' < backup.sql
docker compose start web scheduler sentinel
```

如果来源是项目旧版 SQLite，可把数据库复制到本机临时目录，然后在容器网络内执行 `scripts/migrate_sqlite_to_mysql.py`。迁移前务必同时保留原库与 MySQL 备份。

## 备份与恢复

调度器默认每 24 小时生成一次 gzip 压缩 SQL，保存在 `state_data` 卷的 `/data/backups/mysql-daily`。

立即备份：

```bash
docker compose exec scheduler python backup_mysql.py
```

复制备份到当前目录：

```bash
docker compose cp scheduler:/data/backups/mysql-daily ./backups-export
```

恢复前应停止写入服务，并在独立环境验证备份可读性。

## 运维

```bash
docker compose ps
docker compose logs --tail=200 web scheduler sentinel mysql redis
docker compose restart web
docker compose pull mysql redis
docker compose up -d --build
```

`docker compose down` 会保留命名卷。`docker compose down -v` 会永久删除数据库、缓存、状态和备份卷，只能在确认无需数据后使用。
