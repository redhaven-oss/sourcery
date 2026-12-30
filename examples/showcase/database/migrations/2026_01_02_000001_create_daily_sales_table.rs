use laravel::db::Transaction;

pub async fn migrate(tx: &mut Transaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("daily_sales", |table| {
            table.id();
            table.string("tenant_id").length(63);
            table.date("day");
            table.big_integer("total_cents");
            table.string("total_currency").length(3);

            table.unique(["tenant_id", "day", "total_currency"]);
        })
        .await
}
