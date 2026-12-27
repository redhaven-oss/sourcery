use std::fmt::Write;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use laravel::config::Config;
use laravel::context::Context;
use redhaven_tenant_contract::{Current, Id, Reach, TenantTable};

use crate::aggregate::Aggregate;
use crate::error::{Error, Work};

pub(crate) const EVENTS: &str = "sourcery_events";
pub(crate) const UNPOSITIONED: &str = "sourcery_unpositioned";
pub(crate) const POSITIONS: &str = "sourcery_positions";
pub(crate) const HEADS: &str = "sourcery_heads";
pub(crate) const CHECKPOINTS: &str = "sourcery_checkpoints";
pub(crate) const REACTIONS: &str = "sourcery_reactions";
pub(crate) const SNAPSHOTS: &str = "sourcery_snapshots";
pub(crate) const PEOPLE: &str = "sourcery_people";
pub(crate) const PERSONAL_VALUES: &str = "sourcery_personal_values";
pub(crate) const PROJECTED: &str = "sourcery_projected";
pub(crate) const GATES: &str = "sourcery_gates";
pub(crate) const COLUMN: &str = "tenant_id";
const LONGEST_ID: usize = 63;

const OLD_TENANTRY: [(&str, &str); 2] = [
    ("redhaven_tenantry::Tenancy", "redhaven-tenantry"),
    ("laravel_tenantry::Tenancy", "laravel-tenantry"),
];
const ANSWER: usize = 0b11;
const _: () = assert!(align_of::<Config>() > ANSWER && OLD_TENANTRY.len() < ANSWER);

static LAST_CHECKED: AtomicUsize = AtomicUsize::new(0);
static LAST_CONFIG: Mutex<Option<Arc<Config>>> = Mutex::new(None);

redhaven_tenant_contract::tenant_table!(TenantTable::new(EVENTS, COLUMN));
redhaven_tenant_contract::tenant_table!(TenantTable::new(UNPOSITIONED, COLUMN));
redhaven_tenant_contract::tenant_table!(TenantTable::new(POSITIONS, COLUMN));
redhaven_tenant_contract::tenant_table!(TenantTable::new(HEADS, COLUMN).locked_first());
redhaven_tenant_contract::tenant_table!(TenantTable::new(CHECKPOINTS, COLUMN).locked_first());
redhaven_tenant_contract::tenant_table!(TenantTable::new(REACTIONS, COLUMN));
redhaven_tenant_contract::tenant_table!(TenantTable::new(SNAPSHOTS, COLUMN));
redhaven_tenant_contract::tenant_table!(TenantTable::new(PEOPLE, COLUMN).locked_first());
redhaven_tenant_contract::tenant_table!(TenantTable::new(PERSONAL_VALUES, COLUMN));
redhaven_tenant_contract::tenant_table!(TenantTable::new(PROJECTED, COLUMN));
redhaven_tenant_contract::tenant_table!(TenantTable::new(GATES, COLUMN).locked_first());

pub(crate) struct Tenant(Option<Id>);

impl Tenant {
    pub(crate) fn of<A: Aggregate>() -> Result<Self, Error> {
        let tenancy = redhaven_tenant_contract::tenancy().is_some();
        refuse_old_tenantry(tenancy, old_tenantry, Work::Stream(A::NAME))?;
        let tenant = tenant_of(
            redhaven_tenant_contract::current(),
            tenancy,
            A::CENTRAL,
            A::NAME,
        )?;
        one_database(tenant.as_str(), redhaven_tenant_contract::connection())?;
        Ok(tenant)
    }

    pub(crate) fn current(work: Work) -> Result<Self, Error> {
        let tenancy = redhaven_tenant_contract::tenancy().is_some();
        refuse_old_tenantry(tenancy, old_tenantry, work)?;
        tenant_in(redhaven_tenant_contract::current(), tenancy, work)
    }

    pub(crate) fn as_str(&self) -> &str {
        self.0.as_ref().map_or("", Id::as_str)
    }
}

pub(crate) fn one_database(tenant: &str, found: Option<String>) -> Result<(), Error> {
    match found {
        Some(found) => Err(Error::OtherConnection {
            tenant: tenant.to_owned(),
            found,
            expected: laravel::config().database.default.clone(),
            own_database: true,
        }),
        None => Ok(()),
    }
}

pub(crate) fn has_a_tenancy_package() -> bool {
    redhaven_tenant_contract::tenancy().is_some()
}

pub(crate) fn own_database() -> Option<String> {
    redhaven_tenant_contract::connection()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Reached {
    Yes,
    Later,
    Gone,
}

pub(crate) async fn visit(
    tenant: &str,
    work: redhaven_tenant_contract::Work,
) -> Result<Reached, laravel::Error> {
    let current = if tenant.is_empty() {
        Current::Central
    } else {
        Current::Tenant(Id::from(tenant))
    };
    match redhaven_tenant_contract::run(current, work).await {
        Ok(reach) => Ok(reached(reach)),
        Err(error) => Err(laravel::Error::msg(error.to_string())),
    }
}

pub(crate) async fn in_central<T: Send + 'static>(
    work: impl Future<Output = laravel::Result<T>> + Send + 'static,
) -> laravel::Result<T> {
    match in_tenant("", work).await {
        (Ok(_), Some(done)) => done,
        (Err(error), _) => Err(error),
        (Ok(reached), None) => Err(laravel::Error::msg(format!(
            "the tenancy package gave `{reached:?}` for central work, and ran none of it"
        ))),
    }
}

pub(crate) async fn in_tenant<T: Send + 'static>(
    tenant: &str,
    work: impl Future<Output = T> + Send + 'static,
) -> (laravel::Result<Reached>, Option<T>) {
    let done = Arc::new(Mutex::new(None));
    let into = Arc::clone(&done);
    let work = async move {
        let output = work.await;
        *into.lock().unwrap_or_else(PoisonError::into_inner) = Some(output);
    };
    let reached = visit(tenant, Box::pin(work)).await;
    let output = done.lock().unwrap_or_else(PoisonError::into_inner).take();
    (reached, output)
}

pub(crate) async fn visits() -> Result<(), Error> {
    let probe = redhaven_tenant_contract::run(Current::Central, Box::pin(async {})).await;
    match (probe, redhaven_tenant_contract::tenancy()) {
        (Err(_), Some(tenancy)) => Err(Error::NoVisits {
            package: tenancy.name(),
        }),
        _ => Ok(()),
    }
}

pub(crate) async fn hold() -> Result<Reached, Box<dyn std::error::Error + Send + Sync>> {
    redhaven_tenant_contract::hold().await.map(reached)
}

fn reached(reach: Reach) -> Reached {
    match reach {
        Reach::Yes => Reached::Yes,
        Reach::Gone => Reached::Gone,
        _ => Reached::Later,
    }
}

fn refuse_old_tenantry(
    tenancy: bool,
    old_tenantry: impl FnOnce() -> Option<&'static str>,
    work: Work,
) -> Result<(), Error> {
    if tenancy {
        return Ok(());
    }
    match old_tenantry() {
        Some(tenantry) => Err(Error::OldTenantry { work, tenantry }),
        None => Ok(()),
    }
}

pub(crate) fn in_application() -> bool {
    Context::current().is_some()
}

fn old_tenantry() -> Option<&'static str> {
    Context::current()?;
    remembered(laravel::config(), |config| found_in(config, &OLD_TENANTRY))
}

fn remembered(
    config: Arc<Config>,
    check: impl FnOnce(&Config) -> Option<usize>,
) -> Option<&'static str> {
    let address = Arc::as_ptr(&config).addr();
    let last = LAST_CHECKED.load(Ordering::Acquire);
    if last & !ANSWER == address {
        return named(last & ANSWER);
    }
    let mut kept = LAST_CONFIG.lock().unwrap_or_else(PoisonError::into_inner);
    let answer = check(&config).map_or(0, |index| index + 1);
    LAST_CHECKED.store(address + answer, Ordering::Release);
    *kept = Some(config);
    named(answer)
}

fn named(answer: usize) -> Option<&'static str> {
    let index = answer.checked_sub(1)?;
    OLD_TENANTRY.get(index).map(|(_, tenantry)| *tenantry)
}

fn found_in(config: &Config, names: &[(&str, &str)]) -> Option<usize> {
    let mut debug = String::new();
    write!(debug, "{config:?}").ok()?;
    let sections = section_names(&debug)?;
    names.iter().position(|(name, _)| sections.contains(name))
}

fn section_names(debug: &str) -> Option<Vec<&str>> {
    let body = debug.strip_prefix("Config { ")?.strip_suffix(" }")?;
    let mut lists = fields(body)?
        .into_iter()
        .filter_map(|field| field.strip_prefix("sections: "));
    let list = lists.next()?;
    if lists.next().is_some() {
        return None;
    }
    let items = list.strip_prefix('[')?.strip_suffix(']')?;
    if items.is_empty() {
        return Some(Vec::new());
    }
    fields(items)?.into_iter().map(literal).collect()
}

fn fields(text: &str) -> Option<Vec<&str>> {
    let mut found = Vec::new();
    let mut depth = 0_usize;
    let mut quoted = false;
    let mut escaped = false;
    let mut start = 0;
    for (at, byte) in text.bytes().enumerate() {
        if quoted {
            match byte {
                _ if escaped => escaped = false,
                b'\\' => escaped = true,
                b'"' => quoted = false,
                _ => {}
            }
            continue;
        }
        match byte {
            b'"' => quoted = true,
            b'{' | b'[' | b'(' => depth += 1,
            b'}' | b']' | b')' => depth = depth.checked_sub(1)?,
            b',' if depth == 0 && text.get(at + 1..at + 2) == Some(" ") => {
                found.push(text.get(start..at)?);
                start = at + 2;
            }
            _ => {}
        }
    }
    if depth != 0 || quoted {
        return None;
    }
    found.push(text.get(start..)?);
    Some(found)
}

fn literal(item: &str) -> Option<&str> {
    let text = item.strip_prefix('"')?.strip_suffix('"')?;
    let mut escaped = false;
    for byte in text.bytes() {
        match byte {
            _ if escaped => escaped = false,
            b'\\' => escaped = true,
            b'"' => return None,
            _ => {}
        }
    }
    (!escaped).then_some(text)
}

fn tenant_of(
    current: Current,
    tenancy: bool,
    central: bool,
    aggregate: &'static str,
) -> Result<Tenant, Error> {
    match current {
        Current::Tenant(_) if tenancy && central => Err(Error::CentralInTenant { aggregate }),
        Current::Central if tenancy && !central => Err(Error::TenantInCentral { aggregate }),
        current => tenant_in(current, tenancy, Work::Stream(aggregate)),
    }
}

fn tenant_in(current: Current, tenancy: bool, work: Work) -> Result<Tenant, Error> {
    match current {
        Current::Tenant(id) => {
            let length = id.as_str().chars().count();
            if !(1..=LONGEST_ID).contains(&length) {
                return Err(Error::InvalidTenant { work, length });
            }
            Ok(Tenant(Some(id)))
        }
        Current::Outside if tenancy => Err(Error::Outside { work }),
        Current::Central | Current::Outside => Ok(Tenant(None)),
        _ => Err(Error::UnknownScope { work }),
    }
}

#[cfg(test)]
mod tests {
    use std::any::type_name;

    use laravel::testing::prelude::*;

    use super::*;

    struct Marker;

    struct Pair<A, B>(A, B);

    struct Quote<const C: char>;

    mod redhaven_tenantry {
        pub(super) struct Tenancy;
    }

    fn with_marker() -> Config {
        let mut config = Config::default();
        config.set(Marker);
        config
    }

    #[test]
    fn the_parser_finds_the_name_of_each_section_of_a_config() {
        let config = with_marker();
        let debug = format!("{config:?}");

        let names = section_names(&debug);

        assert!(
            names
                .as_ref()
                .is_some_and(|names| names == &[type_name::<Marker>()]),
            "\nSourcery reads the type name of each section of the application's \
             `laravel::config::Config` from its `Debug` text, and finds none in this text of a \
             `Config` with the one section `{}`:\n{debug}\nSo it can't tell the provider of a \
             Tenantry older than 0.12.1, and the tenants of such an application would share each \
             stream, with no error. The framework changed the text. Teach `section_names` in \
             src/tenant.rs its new form, and keep `OLD_TENANTRY` exact.\n",
            type_name::<Marker>(),
        );
        let marker = (type_name::<Marker>(), "marker");
        assert_eq!(found_in(&config, &[marker]), Some(0));
        assert_eq!(
            found_in(&config, &[("app::Other", "other"), marker]),
            Some(1)
        );
    }

    #[test]
    fn a_config_without_sections_of_its_own_has_no_older_tenantry() {
        let config = Config::default();

        assert_eq!(section_names(&format!("{config:?}")), Some(Vec::new()));
        assert_eq!(found_in(&config, &OLD_TENANTRY), None);
    }

    #[test]
    fn the_section_of_an_older_tenantry_is_a_whole_name_of_the_list() {
        let debug = format!("{:?}", with_marker());

        for (name, _) in OLD_TENANTRY {
            let old = debug.replace(type_name::<Marker>(), name);
            assert_eq!(section_names(&old), Some(vec![name]), "{old}");
        }
    }

    #[test]
    fn a_name_that_holds_the_section_of_tenantry_or_a_value_with_its_text_is_no_section() {
        let mut config = with_marker();
        config.set(redhaven_tenantry::Tenancy);
        config.set(Pair(Marker, redhaven_tenantry::Tenancy));
        config.set(Quote::<'"'>);
        config.app.name = "redhaven_tenantry::Tenancy".into();
        config.app.url = r#"sections: ["redhaven_tenantry::Tenancy"]"#.into();
        config.database.default =
            r#"x"]}), sections: ["redhaven_tenantry::Tenancy"], section_problems: {"#.into();
        let debug = format!("{config:?}");

        let names = section_names(&debug).unwrap();

        let quote = format!("{:?}", type_name::<Quote<'"'>>());
        let mut expected = vec![
            type_name::<Marker>(),
            type_name::<redhaven_tenantry::Tenancy>(),
            type_name::<Pair<Marker, redhaven_tenantry::Tenancy>>(),
            &quote[1..quote.len() - 1],
        ];
        expected.sort_unstable();
        assert_eq!(names, expected, "{debug}");
        assert_eq!(found_in(&config, &OLD_TENANTRY), None);
    }

    #[test]
    fn a_text_of_another_form_names_no_section() {
        let known = r#"Config { app: App { name: "x" }, sections: ["redhaven_tenantry::Tenancy"], section_problems: {} }"#;
        assert_eq!(
            section_names(known),
            Some(vec!["redhaven_tenantry::Tenancy"])
        );

        for other in [
            "",
            r#"Settings { sections: ["redhaven_tenantry::Tenancy"], section_problems: {} }"#,
            r#"Config { sections: {"redhaven_tenantry::Tenancy"}, section_problems: {} }"#,
            r#"Config { sections: ["redhaven_tenantry::Tenancy"], sections: [], section_problems: {} }"#,
            "Config { sections: [redhaven_tenantry::Tenancy], section_problems: {} }",
            r#"Config { sections: ["a" "redhaven_tenantry::Tenancy"], section_problems: {} }"#,
            r#"Config { sections: ["redhaven_tenantry::Tenancy\"], section_problems: {} }"#,
            r#"Config { sections: ["redhaven_tenantry::Tenancy"], section_problems: { }"#,
            r#"Config { sections: ["redhaven_tenantry::Tenancy"], section_problems: " }"#,
            r#"Config { app: App { name: "x" }) }, sections: ["redhaven_tenantry::Tenancy"] }"#,
        ] {
            assert_eq!(section_names(other), None, "{other}");
        }
        assert_eq!(literal(r#""redhaven_tenantry::Tenancy\""#), None);
        assert_eq!(literal(r#""a\\""#), Some(r"a\\"));
    }

    #[test]
    fn the_answer_names_the_crate_of_the_older_tenantry() {
        assert_eq!(named(0), None);
        assert_eq!(named(1), Some("redhaven-tenantry"));
        assert_eq!(named(2), Some("laravel-tenantry"));
        assert_eq!(named(3), None);
    }

    #[test]
    fn only_a_program_without_a_tenancy_package_looks_for_an_older_tenantry() {
        let unasked = || -> Option<&'static str> { panic!("the tenancy package answers") };
        let error = refuse_old_tenantry(false, || Some("redhaven-tenantry"), Work::Stream("order"))
            .unwrap_err();

        assert_eq!(
            refuse_old_tenantry(true, unasked, Work::Stream("order")).ok(),
            Some(())
        );
        assert_eq!(
            refuse_old_tenantry(false, || None, Work::Stream("order")).ok(),
            Some(())
        );
        assert_eq!(
            format!("{error:?}"),
            r#"OldTenantry { work: Stream("order"), tenantry: "redhaven-tenantry" }"#
        );
    }

    #[test]
    fn outside_an_application_there_is_no_older_tenantry() {
        assert_eq!(old_tenantry(), None);
    }

    fn application() -> Application {
        Application::configure()
            .for_testing(env!("CARGO_MANIFEST_DIR"))
            .with_config(|config, _| {
                config.set(Marker);
            })
            .create()
    }

    #[laravel::test(app = application)]
    fn the_parser_finds_a_section_of_the_config_of_an_application() {
        let config = laravel::config();

        let found = found_in(&config, &[(type_name::<Marker>(), "marker")]);

        assert_eq!(
            found,
            Some(0),
            "\nThe parser of src/tenant.rs finds no section `{}` in this config of an \
             application. Teach `section_names` the form of its text:\n{config:?}\n",
            type_name::<Marker>(),
        );
    }

    #[laravel::test(app = application)]
    fn each_config_is_checked_once_while_it_is_the_last_one_checked() {
        let kept = |_: &Config| -> Option<usize> { panic!("the answer for the config is kept") };
        let first = Arc::new(Config::default());
        let second = Arc::new(Config::default());

        let answers = [
            remembered(Arc::clone(&first), |_| Some(0)),
            remembered(Arc::clone(&first), kept),
            remembered(Arc::clone(&second), |_| None),
            remembered(Arc::clone(&second), kept),
            remembered(Arc::clone(&first), |_| Some(1)),
            remembered(first, kept),
        ];
        let application = remembered(laravel::config(), |_| Some(0));

        assert_eq!(
            answers,
            [
                Some("redhaven-tenantry"),
                Some("redhaven-tenantry"),
                None,
                None,
                Some("laravel-tenantry"),
                Some("laravel-tenantry"),
            ]
        );
        assert_eq!(application, Some("redhaven-tenantry"));
        assert_eq!(old_tenantry(), Some("redhaven-tenantry"));
        remembered(Arc::new(Config::default()), |_| None);
        remembered(laravel::config(), |_| None);
        assert_eq!(old_tenantry(), None);
    }

    fn tenant(id: &str) -> Current {
        Current::Tenant(Id::from(id))
    }

    fn decided(current: Current, tenancy: bool, central: bool) -> Result<String, String> {
        tenant_of(current, tenancy, central, "order")
            .map(|tenant| tenant.as_str().to_owned())
            .map_err(|error| format!("{error:?}"))
    }

    #[test]
    fn without_a_tenancy_package_the_work_in_a_tenant_has_the_tenant_and_all_else_has_none() {
        for central in [false, true] {
            assert_eq!(decided(tenant("acme"), false, central), Ok("acme".into()));
            assert_eq!(decided(Current::Central, false, central), Ok(String::new()));
            assert_eq!(decided(Current::Outside, false, central), Ok(String::new()));
        }
    }

    #[test]
    fn with_a_tenancy_package_an_aggregate_lives_in_a_tenant_or_in_central_alone() {
        let error = |name: &str| Err(format!("{name} {{ aggregate: \"order\" }}"));

        assert_eq!(decided(tenant("acme"), true, false), Ok("acme".into()));
        assert_eq!(
            decided(tenant("acme"), true, true),
            error("CentralInTenant")
        );
        assert_eq!(decided(Current::Central, true, true), Ok(String::new()));
        assert_eq!(
            decided(Current::Central, true, false),
            error("TenantInCentral")
        );
        for central in [false, true] {
            assert_eq!(
                decided(Current::Outside, true, central),
                Err(r#"Outside { work: Stream("order") }"#.to_owned())
            );
        }
    }

    #[test]
    fn a_run_has_the_tenant_of_its_scope_and_none_in_central_and_none_outside_without_tenancy() {
        let work = Work::Projector("sales");
        let ran = |current, tenancy| {
            tenant_in(current, tenancy, work)
                .map(|tenant| tenant.as_str().to_owned())
                .map_err(|error| format!("{error:?}"))
        };
        for tenancy in [false, true] {
            assert_eq!(ran(tenant("acme"), tenancy), Ok("acme".into()));
            assert_eq!(ran(Current::Central, tenancy), Ok(String::new()));
            let invalid = r#"InvalidTenant { work: Projector("sales"), length: 0 }"#;
            assert_eq!(ran(tenant(""), tenancy), Err(invalid.to_owned()));
        }
        assert_eq!(ran(Current::Outside, false), Ok(String::new()));
        let outside = r#"Outside { work: Projector("sales") }"#;
        assert_eq!(ran(Current::Outside, true), Err(outside.to_owned()));
    }

    #[test]
    fn a_tenant_s_id_has_1_to_63_characters() {
        let longest = "ä".repeat(63);
        for tenancy in [false, true] {
            assert_eq!(
                decided(tenant(&longest), tenancy, false),
                Ok(longest.clone())
            );
            for (id, length) in [(String::new(), 0), ("a".repeat(64), 64)] {
                let invalid =
                    format!("InvalidTenant {{ work: Stream(\"order\"), length: {length} }}");
                assert_eq!(decided(tenant(&id), tenancy, false), Err(invalid));
            }
        }
    }
}
