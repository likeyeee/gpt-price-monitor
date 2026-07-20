# 架构与数据流

## 设计目标

原生产环境将 Web/数据库与爬虫放在两台服务器，通过 SSH 隧道连接 MySQL 和 Redis。统一部署版本将它们放进同一个 Compose 网络，消除隧道、主机级 systemd 单元和重复源码，同时保持原有的锁、冷却、限速和数据模型。

## 运行组件

| 组件 | 生命周期 | 职责 |
|---|---|---|
| `mysql` | 常驻 | 权威业务数据和历史价格 |
| `redis` | 常驻 | 缓存、队列、数据版本、分布式锁和运行状态 |
| `web` | 常驻 | 仪表盘、Canvas 走势图、健康检查和受保护 API |
| `scheduler` | 常驻 | 在独立线程中调度采集、发现和备份子进程 |
| `sentinel` | 常驻 | 快速轮询重点店铺，二次确认突发低价 |

Docker 的 `restart: unless-stopped` 与健康检查替代原 `gpt-guard.py`；采集器自身的孤儿轮次恢复逻辑继续负责异常中断后的数据库状态修复。

## 数据采集顺序

1. `scheduler` 在启动延迟后运行 `scrape_gpt.py`。
2. 采集器取得 Redis `collection` 锁，将已知店铺放入 Redis 队列。
3. 多进程 Worker 读取公开商品接口；所有请求通过共享的 2 秒平台限速文件。
4. Worker 取得 `db-write` 锁后分批写入 MySQL，并更新 Redis 数据版本。
5. `shop_discoverer.py` 周期性轮换搜索源、历史索引和递归商品关键词；若采集或哨兵正在运行，则本轮安全延后。
6. `price_sentinel.py` 每分钟挑选重点店铺，发现候选低价后等待并重新请求确认，再写入 `low_price_alerts`。
7. Web 根据 Redis 数据版本刷新缓存，并按小时最低价生成 30 天趋势。

## 并发与限速

- `collection`：避免完整采集与发现任务同时修改共享表。
- `discovery`：避免重复发现轮次。
- `sentinel`：让发现任务识别哨兵活跃周期。
- `shop:<token>`：避免哨兵与完整采集同时抓取同一店铺。
- `db-write`：串行化跨进程批量写入，避免写锁超时。
- `GPT_PLATFORM_RATE_FILE`：在 `scheduler` 与 `sentinel` 容器之间共享请求起始时间。
- `GPT_PLATFORM_COOLDOWN_FILE`：遇到 403/429 或反机器人页面后跨容器暂停请求。

## 持久化

| 卷 | 内容 |
|---|---|
| `mysql_data` | MySQL 表与索引 |
| `redis_data` | Redis AOF |
| `state_data` | 轮换游标、冷却状态、Web 缓存和压缩备份 |
| `runtime_data` | 共享限速与本地进程锁 |

生产数据不会写入代码目录，也不会进入镜像或 Git。
