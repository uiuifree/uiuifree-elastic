# 変更履歴

この crate の利用者に関係する変更をこのファイルに記録します。

書き方は [Keep a Changelog](https://keepachangelog.com/ja/1.1.0/) に、版の付け方は [Semantic Versioning](https://semver.org/lang/ja/) に従います。

## [0.3.1] - 2026-12-22

### 追加

- README と LICENSE（MIT）を足した。README には接続・登録・取得・検索・スクロール・一括登録などの使い方を書いた
- 公開しているすべての型・関数と `ElasticError` の各ケースに説明を書いた。どの場合にどのエラー・`Ok(None)`・`false` を返すかは docs.rs で確かめられる

### 変更

- crates.io に出る説明を「Elasticsearch の検索・取得・登録・インデックス操作を短く書ける薄いラッパー」にし、リポジトリへのリンクを足した

## [0.3.0] - 2026-12-22

### 変更

- **互換性の変更:** 依存の `elasticsearch` を 8.5.0-alpha.1 から 9.1.0-alpha.1 に上げた。`ElasticApi::new` が受け取り `el_client`・`el_single_node` が返す `Elasticsearch` と、外に出している `Url`・`elasticsearch::http::transport` の型は `elasticsearch` 9.1 の型になるので、これらを利用側で `elasticsearch` の型と混ぜて使っている場合は、利用側の `elasticsearch` も 9.1 に上げる。`ElasticApi` の各 API の使い方は変わらない
