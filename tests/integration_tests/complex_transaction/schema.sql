DROP TABLE IF EXISTS order_items;

DROP TABLE IF EXISTS orders;

DROP TABLE IF EXISTS inventory;

DROP TABLE IF EXISTS accounts;

DROP TABLE IF EXISTS transaction_history;

DROP TABLE IF EXISTS comments;

DROP TABLE IF EXISTS likes;

DROP TABLE IF EXISTS post_tags;

DROP TABLE IF EXISTS posts;

DROP TABLE IF EXISTS follows;

DROP TABLE IF EXISTS users;

DROP TABLE IF EXISTS txn_sequence;

CREATE TABLE inventory (
        product_id BIGINT PRIMARY KEY,
        product_name VARCHAR(100),
        stock INT NOT NULL,
        total_sold BIGINT DEFAULT 0,
        version BIGINT DEFAULT 0,
        updated_at BIGINT
    );

CREATE TABLE orders (
        order_id BIGINT PRIMARY KEY,
        user_id BIGINT NOT NULL,
        total_amount DECIMAL(10,2) NOT NULL,
        item_count INT NOT NULL,
        status TINYINT NOT NULL DEFAULT 0, -- 0:created, 1:cancelled
        created_at BIGINT,
        updated_at BIGINT,
        KEY idx_user (user_id),
        KEY idx_status (status)
    );

CREATE TABLE order_items (
        id BIGINT AUTO_INCREMENT PRIMARY KEY,
        order_id BIGINT NOT NULL,
        product_id BIGINT NOT NULL,
        quantity INT NOT NULL,
        price DECIMAL(10,2) NOT NULL,
        KEY idx_order (order_id),
        KEY idx_product (product_id),
        UNIQUE KEY uk_order_product (order_id, product_id)
    );

CREATE TABLE accounts (
        account_id BIGINT PRIMARY KEY,
        user_id BIGINT NOT NULL,
        balance DECIMAL(15,2) NOT NULL,
        total_in DECIMAL(15,2) DEFAULT 0,
        total_out DECIMAL(15,2) DEFAULT 0,
        version BIGINT DEFAULT 0,
        updated_at BIGINT,
        KEY idx_user (user_id)
    );

CREATE TABLE transaction_history (
        id BIGINT AUTO_INCREMENT PRIMARY KEY,
        from_account BIGINT,
        to_account BIGINT,
        amount DECIMAL(15,2) NOT NULL,
        tx_type TINYINT NOT NULL, -- 1:transfer, 2:deposit, 3:withdraw
        created_at BIGINT,
        KEY idx_from (from_account),
        KEY idx_to (to_account)
    );

CREATE TABLE users (
        user_id BIGINT PRIMARY KEY,
        username VARCHAR(50) NOT NULL,
        post_count INT DEFAULT 0,
        follower_count INT DEFAULT 0,
        following_count INT DEFAULT 0,
        like_count INT DEFAULT 0,
        version BIGINT DEFAULT 0,
        UNIQUE KEY uk_username (username)
    );

CREATE TABLE follows (
        id BIGINT AUTO_INCREMENT PRIMARY KEY,
        follower_id BIGINT NOT NULL,
        following_id BIGINT NOT NULL,
        created_at BIGINT,
        UNIQUE KEY uk_follow (follower_id, following_id),
        KEY idx_follower (follower_id),
        KEY idx_following (following_id)
    );

CREATE TABLE posts (
        post_id BIGINT PRIMARY KEY,
        user_id BIGINT NOT NULL,
        content TEXT,
        like_count INT DEFAULT 0,
        comment_count INT DEFAULT 0,
        status TINYINT DEFAULT 0, -- 0:active, 1:deleted
        created_at BIGINT,
        KEY idx_user (user_id)
    );

CREATE TABLE post_tags (
        id BIGINT AUTO_INCREMENT PRIMARY KEY,
        post_id BIGINT NOT NULL,
        tag VARCHAR(50) NOT NULL,
        KEY idx_post (post_id),
        KEY idx_tag (tag),
        UNIQUE KEY uk_post_tag (post_id, tag)
    );

CREATE TABLE likes (
        id BIGINT AUTO_INCREMENT PRIMARY KEY,
        user_id BIGINT NOT NULL,
        post_id BIGINT NOT NULL,
        created_at BIGINT,
        UNIQUE KEY uk_user_post (user_id, post_id),
        KEY idx_post (post_id)
    );

CREATE TABLE comments (
        comment_id BIGINT AUTO_INCREMENT PRIMARY KEY,
        post_id BIGINT NOT NULL,
        user_id BIGINT NOT NULL,
        content VARCHAR(500),
        created_at BIGINT,
        KEY idx_post (post_id),
        KEY idx_user (user_id)
    );

CREATE TABLE txn_sequence (
        id BIGINT PRIMARY KEY,
        seq_no BIGINT NOT NULL,
        tx_type VARCHAR(50),
        created_at BIGINT,
        KEY idx_seq (seq_no)
    );
