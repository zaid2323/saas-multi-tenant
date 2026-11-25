import {randomUUID} from "node:crypto";
import pg from "pg";

const pool = new pg.Pool({
  connectionString: process.env.ORDER_DATABASE_URL ??
    "postgresql://saas:saas-local-password@127.0.0.1:5432/saas",
});

export async function POST(request) {
  const form = await request.formData();
  const tenant = form.get("tenant");
  const amount = Number(form.get("amount"));
  if (!["atlas", "ocean"].includes(tenant) || !Number.isFinite(amount) || amount <= 0 || amount > 100000) {
    return new Response("Commande invalide", {status: 400});
  }
  const order = {
    tenant_id: tenant, order_id: randomUUID(), status: "CREATED", city: "Casablanca",
    restaurant_id: "R-005", customer_id: "DEMO", amount_mad: Math.round(amount * 100) / 100,
    items_count: 1, distance_km: 3, courier_id: null, event_time: new Date().toISOString(),
  };
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    await client.query("INSERT INTO orders (tenant_id, order_id, status) VALUES ($1, $2, $3)",
      [tenant, order.order_id, order.status]);
    await client.query("INSERT INTO order_outbox (event) VALUES ($1)", [order]);
    await client.query("COMMIT");
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally {
    client.release();
  }
  return Response.redirect(new URL(`/?tenant=${tenant}&created=1`, request.url), 303);
}
