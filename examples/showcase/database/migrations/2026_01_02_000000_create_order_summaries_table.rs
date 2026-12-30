use laravel::db::Transaction;

pub async fn migrate(tx: &mut Transaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("order_summaries", |table| {
            table.string("id");
            table.string("tenant_id").length(63);
            table.string("customer_id");
            table.string("name").nullable();
            table.string("email").nullable();
            table.string("item");
            table.big_integer("total_cents");
            table.string("total_currency").length(3);
            table.string("status");
            table.timestamp("placed_at");

            // The ID of a stream is unique in its shop only.
            table.primary(["tenant_id", "id"]);
            table.index(["tenant_id", "customer_id"]);
            table.index(["tenant_id", "email"]);
        })
        .await
}
