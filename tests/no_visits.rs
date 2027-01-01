//! A tenancy package without `Tenancy::visits`, as Tenantry 0.12.1 is:
//! it can't run background work in its tenants, and its hold can't let a transaction of a tenant
//! commit. So the application doesn't boot.

use laravel::config::database::ConnectionConfig;
use laravel::foundation::Application;
use redhaven_sourcery::Error;
use redhaven_tenant_contract::Tenancy;

redhaven_tenant_contract::tenancy!(Tenancy::new("no_visits"));

#[laravel::test]
async fn an_application_with_a_tenancy_package_without_visits_fails_to_boot_before_any_sql() {
    let nowhere = format!(
        "sqlite://{}/no_visits/none/app.sqlite?mode=ro",
        env!("CARGO_TARGET_TMPDIR")
    );
    let app = Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(redhaven_sourcery::SourceryServiceProvider);
        })
        .with_env("APP_ENV", "production")
        .with_config(move |config, _| {
            config.database.default = "app".into();
            config
                .database
                .add_connection("app", ConnectionConfig::new(nowhere.clone()));
        })
        .create();

    let error = app.boot().await.expect_err("the application doesn't boot");

    assert!(
        matches!(
            error.downcast_ref::<Error>(),
            Some(Error::NoVisits {
                package: "no_visits"
            })
        ),
        "the database doesn't exist, so a statement before the check would fail first: {error:?}"
    );
    assert!(
        error.to_string().contains(
            "the tenancy package `no_visits` can't run background work in its tenants; \
             Sourcery's poller needs a release with `Tenancy::visits`; for Tenantry, move to \
             the `redhaven-tenantry` with the `laravel-rust` version of `redhaven-sourcery`"
        ),
        "{error}"
    );
}
