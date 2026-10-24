-- Один Postgres на три сервіси (окремі бази, як окремі контейнери в docker-compose)
CREATE DATABASE account_db;
CREATE DATABASE transfer_db;
CREATE DATABASE fraud_db;
