#![expect(
    clippy::unused_async,
    clippy::unused_async_trait_impl,
    reason = "the framework takes the handler of a command as an `async fn` alone"
)]

use laravel::console::{Console, clap};

use crate::projector::{Projector, projectors};

#[derive(clap::Parser)]
#[command(
    name = "sourcery:list",
    about = "Lists each projector and each reactor of the program"
)]
pub(crate) struct List {
    #[arg(long, help = "Prints the projectors and the reactors as JSON")]
    json: bool,
}

#[laravel::console::command]
impl List {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let projectors = projectors()?;
        if self.json {
            let listed: Vec<_> = projectors.into_iter().map(json).collect();
            console.line(serde_json::to_string(&listed)?);
        } else if projectors.is_empty() {
            console.info("No projectors or reactors found.");
        } else {
            console.table(
                ["Name", "Kind", "Runs", "Revision", "Events", "Source"],
                projectors.into_iter().map(row),
            );
        }
        Ok(())
    }
}

fn row(projector: &Projector) -> [String; 6] {
    [
        projector.name().to_owned(),
        kind(projector).to_owned(),
        runs(projector).to_owned(),
        revision(projector).map_or_else(|| "-".to_owned(), |revision| revision.to_string()),
        projector.events().join(", "),
        projector.at().to_owned(),
    ]
}

fn json(projector: &Projector) -> serde_json::Value {
    serde_json::json!({
        "name": projector.name(),
        "kind": kind(projector),
        "runs": runs(projector),
        "revision": revision(projector),
        "events": projector.events(),
        "source": projector.at(),
    })
}

const fn kind(projector: &Projector) -> &'static str {
    if projector.is_a_reactor() {
        "reactor"
    } else {
        "projector"
    }
}

const fn runs(projector: &Projector) -> &'static str {
    if projector.is_a_reactor() {
        "on the queue"
    } else if projector.is_synchronous() {
        "in the save"
    } else {
        "in the background"
    }
}

fn revision(projector: &Projector) -> Option<i32> {
    (!projector.is_a_reactor()).then(|| projector.revision())
}
