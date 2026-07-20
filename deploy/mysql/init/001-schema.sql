SET NAMES utf8mb4;

CREATE TABLE IF NOT EXISTS shops (
    token VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    name VARCHAR(512) NOT NULL,
    link TEXT NOT NULL,
    description TEXT NULL,
    sell_count BIGINT NOT NULL DEFAULT 0,
    avatar TEXT NULL,
    first_seen BIGINT NOT NULL,
    last_seen BIGINT NOT NULL,
    active TINYINT(1) NOT NULL DEFAULT 1,
    PRIMARY KEY (token),
    KEY idx_shops_active_seen (active, last_seen)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS goods (
    goods_key VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    shop_token VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    name VARCHAR(512) NOT NULL,
    link TEXT NOT NULL,
    image TEXT NULL,
    category VARCHAR(512) NULL,
    first_seen BIGINT NOT NULL,
    last_seen BIGINT NOT NULL,
    active TINYINT(1) NOT NULL DEFAULT 1,
    PRIMARY KEY (goods_key),
    KEY idx_goods_shop (shop_token),
    KEY idx_goods_active_seen (active, last_seen),
    CONSTRAINT fk_goods_shop FOREIGN KEY (shop_token) REFERENCES shops(token)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS price_snapshots (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    goods_key VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    price DECIMAL(16,4) NOT NULL,
    market_price DECIMAL(16,4) NOT NULL DEFAULT 0,
    stock BIGINT NOT NULL DEFAULT 0,
    timestamp BIGINT NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uq_snapshots_goods_time (goods_key, timestamp),
    KEY idx_snapshots_goods_id (goods_key, id),
    KEY idx_snapshots_time (timestamp),
    CONSTRAINT fk_snapshots_goods FOREIGN KEY (goods_key) REFERENCES goods(goods_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS collection_runs (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    started_at BIGINT NOT NULL,
    finished_at BIGINT NULL,
    status VARCHAR(32) NOT NULL,
    shops_checked INT NOT NULL DEFAULT 0,
    goods_collected INT NOT NULL DEFAULT 0,
    error_count INT NOT NULL DEFAULT 0,
    message TEXT NULL,
    candidates_found INT NOT NULL DEFAULT 0,
    item_links_found INT NOT NULL DEFAULT 0,
    PRIMARY KEY (id),
    KEY idx_collection_runs_finished (finished_at),
    KEY idx_collection_runs_status_started (status, started_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS discovery_candidates (
    token VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    source VARCHAR(64) NOT NULL,
    keyword VARCHAR(512) NULL,
    first_seen BIGINT NOT NULL,
    last_seen BIGINT NOT NULL,
    attempts INT NOT NULL DEFAULT 0,
    status VARCHAR(32) NOT NULL DEFAULT 'pending',
    last_error TEXT NULL,
    PRIMARY KEY (token),
    KEY idx_candidates_status_attempts (status, attempts, first_seen)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS discovery_item_links (
    goods_key VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    source_shop VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    source_goods_key VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    first_seen BIGINT NOT NULL,
    last_seen BIGINT NOT NULL,
    attempts INT NOT NULL DEFAULT 0,
    status VARCHAR(32) NOT NULL DEFAULT 'pending',
    owner_token VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    last_error TEXT NULL,
    PRIMARY KEY (goods_key),
    KEY idx_item_links_status_attempts (status, attempts, first_seen)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS discovery_keywords (
    name VARCHAR(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    source_shop VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    goods_type VARCHAR(32) NULL,
    first_seen BIGINT NOT NULL,
    last_seen BIGINT NOT NULL,
    PRIMARY KEY (name),
    KEY idx_discovery_keywords_seen (last_seen)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS discovery_runs (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    started_at BIGINT NOT NULL,
    finished_at BIGINT NULL,
    status VARCHAR(32) NOT NULL,
    recursive_names INT NOT NULL DEFAULT 0,
    queries_run INT NOT NULL DEFAULT 0,
    item_links INT NOT NULL DEFAULT 0,
    candidates_found INT NOT NULL DEFAULT 0,
    shops_verified INT NOT NULL DEFAULT 0,
    known_shops INT NOT NULL DEFAULT 0,
    error_count INT NOT NULL DEFAULT 0,
    message TEXT NULL,
    PRIMARY KEY (id),
    KEY idx_discovery_runs_finished (finished_at),
    KEY idx_discovery_runs_status_started (status, started_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS low_price_alerts (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    goods_key VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    shop_token VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    product_name VARCHAR(512) NOT NULL,
    old_price DECIMAL(16,4) NOT NULL DEFAULT 0,
    new_price DECIMAL(16,4) NOT NULL,
    stock BIGINT NOT NULL DEFAULT 0,
    reason VARCHAR(32) NOT NULL,
    detected_at BIGINT NOT NULL,
    confirmed_at BIGINT NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'confirmed',
    PRIMARY KEY (id),
    KEY idx_low_alerts_confirmed (confirmed_at),
    KEY idx_low_alerts_goods_confirmed (goods_key, confirmed_at),
    KEY idx_low_alerts_shop_confirmed (shop_token, confirmed_at),
    CONSTRAINT fk_low_alerts_goods FOREIGN KEY (goods_key) REFERENCES goods(goods_key),
    CONSTRAINT fk_low_alerts_shop FOREIGN KEY (shop_token) REFERENCES shops(token)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
