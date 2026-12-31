//! The application of the examples, with an empty SQLite database for each test.

use laravel::config::database::ConnectionConfig;
use laravel::foundation::{Application, ApplicationBuilder};

laravel::db::migrations!(fn migrations = "database/migrations");

fn configure() -> ApplicationBuilder {
    Application::configure().with_providers(|providers| {
        providers.add(redhaven_sourcery::SourceryServiceProvider);
    })
}

pub fn create() -> Application {
    configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_migrations(migrations())
        .with_config(|config, _| {
            let mut memory = ConnectionConfig::new("sqlite::memory:");
            memory.max_connections = 1;
            config.database.default = "app".into();
            config.database.add_connection("app", memory);
        })
        .refresh_database()
        .create()
}
