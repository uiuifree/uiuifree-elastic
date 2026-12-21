use std::fmt::Display;
use std::fmt::Formatter;
/// この crate の API が返すエラー。どれもメッセージを持ち、[`Display`] でそれを出す。
///
/// どの API がどれを返すかは、各 API の説明を見る。
#[derive(Debug)]
pub enum ElasticError {
    /// 接続先を作れなかった、またはリクエストを送れなかった。
    Connection(String),
    /// リクエストを送れなかった。
    Send(String),
    /// 応答を期待した型として読めなかった。
    JsonParse(String),
    /// 期待と違うステータスが返った。ステータスコードと応答の本文を持つ。
    Status(u16, String),
    /// リクエストを送れなかった、または応答がエラーだった。応答の本文などを持つ。
    Response(String),
    /// インデックス・エイリアス・ドキュメントなどが見つからなかった。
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
