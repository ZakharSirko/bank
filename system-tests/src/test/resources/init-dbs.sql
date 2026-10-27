-- One Postgres for three services (separate databases, like the separate containers in docker-compose)
CREATE DATABASE account_db;
CREATE DATABASE transfer_db;
CREATE DATABASE fraud_db;
