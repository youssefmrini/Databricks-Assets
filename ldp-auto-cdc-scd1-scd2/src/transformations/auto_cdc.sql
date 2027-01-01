-- Reject malformed inputs before AUTO CDC evaluates resulting target rows.
CREATE TEMPORARY VIEW valid_events (
  CONSTRAINT has_key_and_sequence EXPECT (customer_id IS NOT NULL AND event_at IS NOT NULL) ON VIOLATION DROP ROW
) AS SELECT * FROM STREAM customer_events;

-- Business time, not batch arrival, determines the current plan.
CREATE OR REFRESH STREAMING TABLE customers_current COMMENT 'Current customer plans ordered by CRM event time';
CREATE FLOW customers_current_flow AS AUTO CDC INTO customers_current
FROM STREAM valid_events
KEYS (customer_id)
APPLY AS DELETE WHEN op = 'DELETE'
SEQUENCE BY event_at
COLUMNS * EXCEPT (op, event_at)
STORED AS SCD TYPE 1;

-- Region corrections should not split plan validity intervals.
CREATE OR REFRESH STREAMING TABLE customers_history COMMENT 'Customer plan history with half-open business-time intervals';
CREATE FLOW customers_history_flow AS AUTO CDC INTO customers_history
FROM STREAM valid_events
KEYS (customer_id)
APPLY AS DELETE WHEN op = 'DELETE'
SEQUENCE BY event_at
COLUMNS * EXCEPT (op, event_at)
STORED AS SCD TYPE 2
TRACK HISTORY ON * EXCEPT (region);
