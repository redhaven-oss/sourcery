use laravel::db;
use laravel::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize, Enum)]
#[serde(rename_all = "UPPERCASE")]
pub enum Currency {
    Eur,
    Usd,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize, db::Embed)]
pub struct Money {
    pub cents: i64,
    pub currency: Currency,
}
