CREATE TABLE readings (
  id          BIGINT AUTO_INCREMENT PRIMARY KEY,
  object_key  VARCHAR(255) UNIQUE,
  state       ENUM('init', 'ready') NOT NULL,
  received_at DATETIME(3) NOT NULL,
  ready_at    DATETIME(3)
);

CREATE TABLE worker_positions (
  name     VARCHAR(64) PRIMARY KEY,
  position VARCHAR(255) NOT NULL
);
