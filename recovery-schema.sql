CREATE TABLE IF NOT EXISTS replication_outbox (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    target_node INT NOT NULL,
    operation_type VARCHAR(10) NOT NULL,
    payment_id INT NOT NULL,
    payload_json JSON NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX replication_pending (target_node, status, payment_id, id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS payment_write_outbox (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    request_id CHAR(36) NOT NULL UNIQUE,
    source_node INT NOT NULL,
    operation_type VARCHAR(10) NOT NULL,
    payment_id INT NOT NULL,
    payload_json JSON NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    error_message VARCHAR(255),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX write_pending (source_node, status, payment_id, id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS payment_write_receipt (
    request_id CHAR(36) PRIMARY KEY,
    payment_id INT NOT NULL,
    operation_type VARCHAR(10) NOT NULL,
    error_message VARCHAR(255)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS replication_receipt (
    target_node INT NOT NULL,
    outbox_id BIGINT NOT NULL,
    PRIMARY KEY (target_node, outbox_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS fragment_seed (
    node_id INT PRIMARY KEY
) ENGINE=InnoDB;
