CREATE SCHEMA IF NOT EXISTS inventory;
CREATE SCHEMA IF NOT EXISTS checkout;
CREATE SCHEMA IF NOT EXISTS catalog;
CREATE SCHEMA IF NOT EXISTS worker;
CREATE SCHEMA IF NOT EXISTS bus;

CREATE TABLE IF NOT EXISTS bus.outbox (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  kind text NOT NULL,
  aggregate_key text NOT NULL,
  correlation_id text NOT NULL,
  occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  data jsonb NOT NULL,
  published_at timestamptz
);
CREATE INDEX IF NOT EXISTS outbox_unpublished ON bus.outbox (id) WHERE published_at IS NULL;
CREATE TABLE IF NOT EXISTS bus.dead_letters (
  consumer text NOT NULL, stream_id text NOT NULL, payload text NOT NULL,
  reason text NOT NULL, failed_at timestamptz NOT NULL DEFAULT now(),
  replayed_at timestamptz, PRIMARY KEY (consumer,stream_id)
);

CREATE TABLE IF NOT EXISTS inventory.stock (
  store_id text NOT NULL, product_id text NOT NULL,
  capacity integer NOT NULL CHECK (capacity >= 0),
  available integer NOT NULL CHECK (available >= 0),
  held integer NOT NULL DEFAULT 0 CHECK (held >= 0),
  sold integer NOT NULL DEFAULT 0 CHECK (sold >= 0),
  version bigint NOT NULL DEFAULT 1,
  generation bigint NOT NULL DEFAULT 1,
  reason text NOT NULL,
  correlation_id text NOT NULL,
  PRIMARY KEY (store_id,product_id),
  CHECK (available::bigint + held + sold = capacity)
);
CREATE TABLE IF NOT EXISTS inventory.reservations (
  id text PRIMARY KEY,
  user_id text NOT NULL,
  store_id text NOT NULL,
  product_id text NOT NULL,
  generation bigint NOT NULL,
  qty integer NOT NULL CHECK (qty > 0),
  state text NOT NULL DEFAULT 'HELD' CHECK (state IN ('HELD','CONFIRMED','RELEASED','EXPIRED')),
  expires_at timestamptz NOT NULL,
  order_id text UNIQUE,
  idem_key text,
  correlation_id text NOT NULL,
  UNIQUE(user_id,idem_key),
  FOREIGN KEY (store_id,product_id) REFERENCES inventory.stock(store_id,product_id)
);
CREATE INDEX IF NOT EXISTS reservations_expiry ON inventory.reservations (expires_at) WHERE state='HELD';

CREATE OR REPLACE FUNCTION inventory.record_snapshot() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE delta integer := 0;
BEGIN
  IF TG_OP = 'UPDATE' AND NEW.generation = OLD.generation THEN
    delta := NEW.sold - OLD.sold;
  END IF;
  INSERT INTO bus.outbox(kind,aggregate_key,correlation_id,data)
  VALUES ('InventoryStockChanged',NEW.store_id||'/'||NEW.product_id,NEW.correlation_id,
    jsonb_build_object('store_id',NEW.store_id,'product_id',NEW.product_id,
      'capacity',NEW.capacity,'available',NEW.available,'held',NEW.held,'sold',NEW.sold,
      'version',NEW.version,'generation',NEW.generation,'reason',NEW.reason,'sold_delta',delta));
  RETURN NEW;
END
$$;
CREATE OR REPLACE TRIGGER stock_outbox AFTER INSERT OR UPDATE ON inventory.stock
FOR EACH ROW EXECUTE FUNCTION inventory.record_snapshot();

CREATE TABLE IF NOT EXISTS checkout.orders (
  id text PRIMARY KEY, user_id text NOT NULL, reservation_id text NOT NULL,
  correlation_id text NOT NULL,
  phase text NOT NULL DEFAULT 'CLAIM' CHECK (phase IN ('CLAIM','PAY','CONFIRM','RELEASE','DONE')),
  status text NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','CONFIRMED','CANCELLED')),
  reason text NOT NULL DEFAULT '', deadline timestamptz NOT NULL,
  next_at timestamptz NOT NULL DEFAULT now(),
  paid boolean NOT NULL DEFAULT false, refund_requested boolean NOT NULL DEFAULT false, UNIQUE(user_id,reservation_id)
);
CREATE INDEX IF NOT EXISTS orders_work ON checkout.orders(next_at) WHERE phase<>'DONE';
CREATE TABLE IF NOT EXISTS checkout.idempotency (
  user_id text NOT NULL, idem_key text NOT NULL, reservation_id text NOT NULL,
  order_id text NOT NULL REFERENCES checkout.orders(id), PRIMARY KEY (user_id,idem_key)
);
CREATE TABLE IF NOT EXISTS checkout.webhooks (
  event_id text PRIMARY KEY, order_id text NOT NULL REFERENCES checkout.orders(id),
  outcome text NOT NULL CHECK (outcome IN ('SUCCEEDED','FAILED'))
);

CREATE TABLE IF NOT EXISTS catalog.products (
  store_id text NOT NULL, product_id text NOT NULL,
  available integer NOT NULL CHECK(available >= 0), version bigint NOT NULL,
  sold integer NOT NULL, updated_at timestamptz NOT NULL,
  PRIMARY KEY (store_id,product_id)
);
CREATE TABLE IF NOT EXISTS worker.payments (
  order_id text PRIMARY KEY, correlation_id text NOT NULL,
  outcome text CHECK (outcome IN ('SUCCEEDED','FAILED')),
  due_at timestamptz NOT NULL, delivered boolean NOT NULL DEFAULT false,
  refunded boolean NOT NULL DEFAULT false
);
CREATE INDEX IF NOT EXISTS payment_work ON worker.payments(due_at) WHERE NOT delivered;
CREATE TABLE IF NOT EXISTS worker.notifications (
  order_id text PRIMARY KEY, event_id bigint NOT NULL,
  status text NOT NULL, reason text NOT NULL,
  correlation_id text NOT NULL, created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS inventory.stores (
  id text PRIMARY KEY,
  lat double precision NOT NULL CHECK (lat BETWEEN -90 AND 90),
  lon double precision NOT NULL CHECK (lon BETWEEN -180 AND 180)
);
CREATE TABLE IF NOT EXISTS catalog.sales (
  event_id bigint PRIMARY KEY, store_id text NOT NULL, product_id text NOT NULL,
  qty integer NOT NULL CHECK(qty>0), sold_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS catalog_sales_velocity ON catalog.sales(store_id,sold_at,product_id);
