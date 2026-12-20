set shell := ["sh", "-c"]
set windows-shell := ["powershell.exe", "-c"]

[doc('Rebuild the aggregates')]
aggregate:
    cargo run -p abyss -- aggregate

[doc('Compile every crate and target without running it')]
check:
    cargo check --workspace --all-targets

[doc('Run the continuous integration pipeline')]
ci:
    cargo +nightly fmt --all --check
    cargo clippy --workspace --all-targets -- -D warnings
    cargo test --workspace

[doc('Crawl until Ctrl+C stops it')]
crawl:
    cargo run -p abyss --profile quick -- crawl

[doc('Stop the database')]
down:
    docker compose down

[doc('Format every crate')]
fmt:
    cargo +nightly fmt --all

[doc('Lint every crate with tigerstyle-lsp and clippy, and check the format')]
lint:
    tigerstyle-lsp check crates --format concise
    cargo clippy --workspace --all-targets
    cargo +nightly fmt --all --check

[default]
[doc('List every recipe')]
list:
    @just --list

[doc('Apply the database migrations')]
migrate:
    cargo run -p abyss -- migrate

[doc('Start the database and serve the API')]
run: up
    cargo run -p abyss-serve --profile quick

[doc('Seed the crawl from the ladders and the configured targets')]
seed:
    cargo run -p abyss -- seed

[doc('Print the row counts, the crawled patches, and the queue catalog')]
statistics:
    cargo run -p abyss -- statistics

[doc('Run the core and collector unit tests')]
test:
    cargo test -p abyss-core -p abyss-collect --lib

[doc('Start the database')]
up:
    docker compose up -d
