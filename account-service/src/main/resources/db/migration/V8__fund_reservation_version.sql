-- Оптимістичний замок резерву: зміна за застарілою копією завершується помилкою, а не тихим перезаписом
ALTER TABLE fund_reservations ADD COLUMN version BIGINT NOT NULL DEFAULT 0;
