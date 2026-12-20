pub(super) async fn migrate(tx: &mut ::laravel::db::Transaction<'_>) -> ::laravel::Result<()> {
    let exact = match tx.driver() {
        ::laravel::db::Driver::MySql => ::core::option::Option::Some("utf8mb4_0900_bin"),
        ::laravel::db::Driver::MariaDb => ::core::option::Option::Some("utf8mb4_nopad_bin"),
        _ => ::core::option::Option::None,
    };
    tx.schema()
        .create("sourcery_signals", |table| {
            table.charset("utf8mb4");
            table.big_integer("id").auto_increment();
            let tenant = table.string("tenant_id").length(63);
            if let ::core::option::Option::Some(collation) = exact {
                tenant.collation(collation);
            }
            table.big_integer("not_before").default(0_i64);
            table.integer("attempts").default(0_i32);

            table.index(["not_before", "id"]).name("sourcery_signals_due");
            table.index(["tenant_id", "id"]).name("sourcery_signals_tenant");
        })
        .await?;
    tx.schema()
        .create("sourcery_poller", |table| {
            table.charset("utf8mb4");
            table.small_integer("id").primary();
            table.string("holder").length(36);
            table.big_integer("beat");
        })
        .await?;
    tx.query("INSERT INTO sourcery_poller (id, holder, beat) VALUES (1, '', 0)")
        .statement()
        .await?;
    ::core::result::Result::Ok(())
}
