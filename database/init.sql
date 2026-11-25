CREATE TABLE orders (
    tenant_id text NOT NULL CHECK (tenant_id IN ('atlas', 'ocean')),
    order_id text NOT NULL,
    status text NOT NULL CHECK (status IN ('CREATED', 'PICKED_UP', 'DELIVERED', 'CANCELLED')),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, order_id)
);

CREATE TABLE order_outbox (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event jsonb NOT NULL
);
