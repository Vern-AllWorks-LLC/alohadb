CREATE EXTENSION pg_realtime;
CREATE TABLE orders (id int PRIMARY KEY, status text);
SELECT pg_realtime_subscribe('orders') AS sub \gset
INSERT INTO orders VALUES (1, 'new');
UPDATE orders SET status = 'shipped' WHERE id = 1;
DELETE FROM orders WHERE id = 1;
SELECT subscription_id = :sub AS same_sub, table_name, operation,
       row_data->>'status' AS status, old_row_data->>'status' AS old_status
  FROM pg_realtime_poll(0) ORDER BY event_id;
SELECT pg_realtime_unsubscribe(:sub);
INSERT INTO orders VALUES (2, 'new');
SELECT count(*) FROM pg_realtime_poll(0);
DROP TABLE orders;
DROP EXTENSION pg_realtime;
