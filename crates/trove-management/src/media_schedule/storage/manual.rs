//! One request per exact media choice. The publication marker outlives a
//! client disconnect and must be reconciled before another command can win.
use super::*;
#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Order {
    pub ticket: String,
    pub request: Option<Request>,
    pub publication: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Request {
    Pending,
    Failed,
}

impl Order {
    pub fn new() -> Self {
        Self {
            ticket: id(),
            request: None,
            publication: None,
        }
    }
    pub fn acknowledge(&mut self) {
        self.request = None;
        self.publication = None;
    }
}
