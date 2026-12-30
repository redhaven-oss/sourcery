use laravel::prelude::*;
use serde::{Deserialize, Serialize};

/// Who works at the desk. The session holds the choice, and each event's metadata holds the actor.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize, Enum)]
#[serde(rename_all = "snake_case")]
pub enum Staff {
    Ada,
    Ben,
    Cleo,
}

impl Staff {
    pub const ALL: [Self; 3] = [Self::Ada, Self::Ben, Self::Cleo];
}
