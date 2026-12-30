use laravel::foundation::ApplicationBuilder;
use laravel::prelude::*;
use redhaven_sourcery::SourceryServiceProvider;
use redhaven_tenantry::{TenantryServiceProvider, by};

use crate::aggregates::order::OrderError;
use crate::models::{DailySale, OrderSummary};
use crate::routes;

laravel::db::migrations!(fn migrations = "database/migrations");

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_migrations(migrations())
        .with_providers(|providers| {
            providers
                .add(
                    TenantryServiceProvider::new()
                        .identify(by::subdomain())
                        .tenant_model::<OrderSummary>()
                        .tenant_model::<DailySale>(),
                )
                .add(SourceryServiceProvider);
        })
        .with_routing(|routing, _| {
            routing.web(routes::web::routes).health("/up");
        })
        .with_errors(|errors, _| {
            // An order that refuses a command sends the user back, with the reason.
            errors.render(|refused: &OrderError, _, _| {
                Some(Redirect::back().with("refused", refused.to_string()).into_response())
            });
        })
}

pub fn create() -> Application {
    configure().create()
}
