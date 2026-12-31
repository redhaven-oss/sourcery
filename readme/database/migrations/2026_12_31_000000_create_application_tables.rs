use laravel::db::Transaction;

pub async fn migrate(tx: &mut Transaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("orders", |table| {
            table.string("tenant_id");
            table.string("id");
            table.big_integer("total");
            table.string("customer_id").nullable();
            table.string("email").nullable();
            table.primary(["tenant_id", "id"]);
        })
        .await?;
    tx.schema()
        .create("activity", |table| {
            table.string("tenant_id");
            table.big_integer("position");
            table.big_integer("user_id");
            table.string("what");
            table.primary(["tenant_id", "position"]);
        })
        .await
}
