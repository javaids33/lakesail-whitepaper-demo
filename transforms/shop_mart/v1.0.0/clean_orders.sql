-- Cancelled orders do not count. The other two tables read this one.
SELECT order_id, day, amount FROM {{orders}} WHERE status <> 'cancelled'
