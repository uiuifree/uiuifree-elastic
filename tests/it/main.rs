//! 結合テスト。ジェネリックな関数のカバレッジを正しく集計するため、
//! 実 Elasticsearch に対するテストとモックサーバのテストを 1 つのバイナリにまとめている。

mod live;
mod mock;

use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct Item {
    pub name: String,
}

pub fn item(name: &str) -> Item {
    Item {
        name: name.to_string(),
    }
}
