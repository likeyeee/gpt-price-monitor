# GPT 账号价格监控

[![CI](https://github.com/3135804887-ops/gpt-price-monitor/actions/workflows/ci.yml/badge.svg)](https://github.com/3135804887-ops/gpt-price-monitor/actions/workflows/ci.yml)

将 GPT 商品店铺发现、全量价格采集、低价哨兵、价格走势图、MySQL、Redis 和备份任务整合在一个 Docker Compose 项目中。仓库不包含生产数据库、日志、服务器地址或任何真实凭据。

> 本项目仅汇总公开可访问的商品信息。部署者需要自行确认目标站点条款、robots 规则、当地法律以及请求频率是否允许自动采集。

## 一键部署

唯一前置条件是已经启动 Docker Desktop，或已安装 Docker Engine 与 Compose 插件。

Linux / macOS：

```bash
git clone https://github.com/3135804887-ops/gpt-price-monitor.git
cd gpt-price-monitor
./deploy.sh
```

Windows PowerShell：

```powershell
git clone https://github.com/3135804887-ops/gpt-price-monitor.git
cd gpt-price-monitor
powershell -ExecutionPolicy Bypass -File .\deploy.ps1
```

部署脚本会在首次启动时自动生成 `.env` 和四个随机凭据，构建镜像、初始化数据库并等待 Web 健康检查通过。默认访问地址：

```text
http://127.0.0.1:8898
```

首次采集会在启动约 30 秒后进行。空数据库刚启动时页面没有商品属于正常现象；完整采集耗时取决于店铺数量和上游限速。

## 架构

```mermaid
flowchart LR
    B[浏览器] --> W[Web / Canvas 看板]
    S[定时调度器] --> C[全量采集]
    S --> D[店铺发现]
    P[低价哨兵] --> U[公开商品接口]
    C --> U
    D --> Q[公开搜索与历史索引]
    W --> M[(MySQL)]
    C --> M
    D --> M
    P --> M
    W --> R[(Redis)]
    C --> R
    D --> R
    P --> R
```

- `web`：Gunicorn + Flask，提供仪表盘、Canvas 走势图和只读 API。
- `scheduler`：分别调度全量采集、店铺发现和每日 MySQL 备份。
- `sentinel`：每分钟轮询重点店铺，并对低价进行二次确认。
- `mysql`：保存店铺、商品、价格快照、发现记录和低价事件。
- `redis`：缓存、数据版本、队列、跨进程锁、冷却与统一限速。

采集、发现和哨兵通过 Redis 锁协调；采集容器共享同一个限速文件，避免合并部署后产生请求突发。更多细节见 [架构说明](docs/ARCHITECTURE.md)。

## 常用命令

```bash
# 服务状态
docker compose ps

# 实时日志
docker compose logs -f web scheduler sentinel

# 手动触发一次采集或发现（已有任务运行时会安全退出）
docker compose exec scheduler python scrape_gpt.py
docker compose exec scheduler python shop_discoverer.py

# 立即备份 MySQL
docker compose exec scheduler python backup_mysql.py

# 更新代码并原地升级
git pull --ff-only
./deploy.sh

# 停止服务但保留数据
docker compose down
```

如需查看备份卷内容：

```bash
docker compose exec scheduler find /data/backups -maxdepth 2 -type f -ls
```

## 配置

首次运行后编辑 `.env`，再执行 `docker compose up -d` 即可应用配置。

| 变量 | 默认值 | 说明 |
|---|---:|---|
| `GPT_WEB_BIND` | `127.0.0.1` | Web 端口绑定地址；局域网访问可改为 `0.0.0.0` |
| `GPT_WEB_PORT` | `8898` | 主机访问端口 |
| `GPT_SCRAPE_WORKERS` | `4` | 全量采集并发数，代码限制为 1–8 |
| `GPT_SCRAPE_INTERVAL_SECONDS` | `600` | 完整采集调度间隔 |
| `GPT_DISCOVERY_INTERVAL_SECONDS` | `900` | 店铺发现调度间隔 |
| `GPT_DISCOVERY_QUERY_BUDGET` | `32` | 每轮发现查询预算 |
| `GPT_DISCOVERY_SOURCES_PER_RUN` | `4` | 每轮轮换搜索源数量 |
| `GPT_SENTINEL_CYCLE_SECONDS` | `60` | 低价哨兵周期 |
| `GPT_SENTINEL_LOW_PRICE` | `10` | 重点低价阈值（人民币） |
| `GPT_MYSQL_BACKUP_RETENTION` | `14` | 保留的压缩备份数量 |
| `GPT_GOOGLE_API_KEY` / `GPT_GOOGLE_CX` | 空 | 可选 Google Custom Search 配置 |
| `GPT_PROXY_POOL` | 空 | 可选代理列表，逗号分隔 |

完整变量及安全默认值见 [.env.example](.env.example)。

## 公网部署

默认只监听本机回环地址。需要公网访问时：

1. 将 `GPT_WEB_BIND` 改为 `0.0.0.0`。
2. 使用 Caddy、Nginx 或云负载均衡提供 HTTPS。
3. 将 `GPT_WEB_COOKIE_SECURE` 改为 `1`。
4. 如反向代理挂载在 `/gpt`，将 `GPT_WEB_COOKIE_PATH` 改为 `/gpt`，并在代理层去掉该前缀后转发到容器。
5. 不要把 MySQL 或 Redis 端口暴露到公网。

详细步骤和数据迁移方式见 [部署与迁移](docs/DEPLOYMENT.md)。

## 开发与验证

```bash
python -m pip install -r requirements.txt
python -m compileall -q app scripts tests
python -m unittest discover -s tests -v
python scripts/scan_secrets.py
docker compose --env-file .env.example config --quiet
docker build -t gpt-price-monitor:test .
```

项目使用 Python 3.12。CI 会执行语法、离线单元测试、敏感信息扫描、Compose 校验和镜像构建。

## 数据与许可

- MySQL、Redis、状态文件和备份均位于 Docker 命名卷，Git 不会追踪。
- `.env` 已加入 `.gitignore`，不得提交。
- 本项目采用 [MIT License](LICENSE)，允许在保留版权和许可声明的前提下使用、修改与分发。
