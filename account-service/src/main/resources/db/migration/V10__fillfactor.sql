-- Запас місця на сторінці (fillfactor 70) для рядків, що оновлюються невдовзі після вставки: нова версія рядка
-- лягає на ту саму сторінку, і PostgreSQL пише в WAL лише змінені байти (стиснення префікса й суфікса), а не весь рядок
-- з JSON-повідомленням. Семантика й гарантії не змінюються; діє на нові сторінки.
ALTER TABLE outbox_events SET (fillfactor = 70);
ALTER TABLE accounts SET (fillfactor = 70);
ALTER TABLE fund_reservations SET (fillfactor = 70);
ALTER TABLE ledger_entries SET (fillfactor = 70);
