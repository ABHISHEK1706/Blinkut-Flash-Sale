WITH stock AS (
  SELECT * FROM inventory.stock WHERE store_id IN (
    'k6-final-hot-3500','k6-final-checkout-3200','k6-final-mixed-500'
  )
),
audit AS (
  SELECT s.store_id,s.product_id,s.capacity,s.available,s.held,s.sold,
         coalesce(r.confirmed_units,0) confirmed_units,
         coalesce(r.held_units,0) held_units,
         r.reservation_count, r.order_count, r.confirmed_orders, r.cancelled_orders,
         r.pending_orders, r.mock_payment_count,r.notification_count,
         greatest(0,s.sold+s.held-s.capacity) oversell_count,
         s.available+s.held+s.sold=s.capacity AND s.sold=coalesce(r.confirmed_units,0)
           AND s.held=coalesce(r.held_units,0) AS invariant_holds
  FROM stock s
  CROSS JOIN LATERAL (
    SELECT sum(i.qty) FILTER (WHERE i.state='CONFIRMED') confirmed_units,
           sum(i.qty) FILTER (WHERE i.state='HELD') held_units,
           count(*) reservation_count,count(o.id) order_count,
           count(*) FILTER (WHERE o.status='CONFIRMED') confirmed_orders,
           count(*) FILTER (WHERE o.status='CANCELLED') cancelled_orders,
           count(*) FILTER (WHERE o.status='PENDING') pending_orders,
           count(p.order_id) mock_payment_count,count(n.order_id) notification_count
    FROM inventory.reservations i
    LEFT JOIN checkout.orders o ON o.user_id=i.user_id AND o.reservation_id=i.id
    LEFT JOIN worker.payments p ON p.order_id=o.id
    LEFT JOIN worker.notifications n ON n.order_id=o.id
    WHERE i.store_id=s.store_id AND i.product_id=s.product_id AND i.generation=s.generation
  ) r
)
SELECT jsonb_pretty(jsonb_agg(to_jsonb(audit) ORDER BY store_id)) FROM audit;
