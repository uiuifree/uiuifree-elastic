use std::fmt::Display;
use std::fmt::Formatter;
#[derive(Debug)]
pub enum ElasticError {
    Connection(String),
    Send(String),
    JsonParse(String),
    Status(u16, String),
    Response(String),
    NotFound(String),
}

impl ElasticError {
    fn error(&self) -> &str {
        match self {
            ElasticError::JsonParse(e)
            | ElasticError::Response(e)
            | ElasticError::Connection(e)
            | ElasticError::Status(_, e)
            | ElasticError::Send(e)
            | ElasticError::NotFound(e) => e,
        }
    }
}

impl Display for ElasticError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.error())
    }
}
