use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::time::Duration;

use abyss_collect::Crawler;
use abyss_core::{CrawlConfig, Platform, now_ms};
use abyss_store::Store;
use rift::{RiotApi, RiotApiConfig};
use tokio::sync::watch;

const CRAWL_DEADLINE: Duration = Duration::from_mins(1);
const MATCHES_PENDING_MAX: i64 = 10_000;
const PLATFORM: Platform = Platform::Kr;
const PRIORITY: i32 = 0;
const REQUESTS_MAX: usize = 1_000;

struct Fixture {
    match_busy: String,
    match_missing: String,
    puuid: String,
}

fn request_target(stream: &TcpStream) -> String {
    let head: Vec<String> = BufReader::new(stream)
        .lines()
        .map(|line| line.expect("read a request line"))
        .take_while(|line| !line.is_empty())
        .collect();

    head[0].split(' ').nth(1).expect("the request line has a target").to_string()
}

fn serve(listener: &TcpListener, fixture: &Fixture, shutdown: &watch::Sender<bool>) {
    let mut matches_requested: u32 = 0;

    for _ in 0..REQUESTS_MAX {
        let (mut stream, _) = listener.accept().expect("accept a request");
        let target = request_target(&stream);
        let is_busy = target.ends_with(&fixture.match_busy);
        let is_missing = target.ends_with(&fixture.match_missing);

        let (status, body) = if is_busy {
            ("503 Service Unavailable", "{}".to_string())
        } else if target.contains(&fixture.puuid) {
            ("200 OK", format!(r#"["{}","{}"]"#, fixture.match_missing, fixture.match_busy))
        } else {
            ("404 Not Found", "{}".to_string())
        };

        let response = format!(
            "HTTP/1.1 {status}\r\nconnection: close\r\ncontent-length: {}\r\n\r\n{body}",
            body.len()
        );

        matches_requested += u32::from(is_busy) + u32::from(is_missing);

        if matches_requested == 2 {
            shutdown.send(true).expect("signal the crawler");
        }

        stream.write_all(response.as_bytes()).expect("write the response");

        if matches_requested == 2 {
            return;
        }
    }
}

#[tokio::test]
async fn crawl_skips_a_missing_match_and_keeps_a_failed_one() {
    let Ok(url) = std::env::var("ABYSS_TEST_DATABASE_URL") else {
        eprintln!("ABYSS_TEST_DATABASE_URL unset; skipping live crawl test");

        return;
    };

    let store = Store::connect_and_migrate(&url).await.expect("connect and migrate");
    let now = now_ms();

    let fixture = Arc::new(Fixture {
        match_busy: format!("KR_{now}1"),
        match_missing: format!("KR_{now}2"),
        puuid: format!("puuid-crawl-{now}"),
    });

    store
        .enqueue_account(&fixture.puuid, PLATFORM.as_str(), PRIORITY, now)
        .await
        .expect("enqueue the account");

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind a loopback port");
    let address = listener.local_addr().expect("read the loopback address");
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let served = Arc::clone(&fixture);

    std::thread::spawn(move || serve(&listener, &served, &shutdown_tx));

    let mut api_config = RiotApiConfig::new("RGAPI-test".to_string());
    api_config.base_url = format!("http://{address}/{{route}}");
    api_config.retry_count = 0;

    let crawl_config = CrawlConfig {
        fetch_rank: false,
        regions: vec![PLATFORM],
        workers_per_route: 1,
        ..CrawlConfig::default()
    };

    let api = Arc::new(RiotApi::new(api_config).expect("build the client"));
    let crawler = Crawler::new(api, store.clone(), Arc::new(crawl_config));

    tokio::time::timeout(CRAWL_DEADLINE, crawler.run(shutdown_rx))
        .await
        .expect("the crawl stops before the deadline")
        .expect("the crawl succeeds");

    let pending = store
        .stale_pending_matches(now_ms() + 1_000, MATCHES_PENDING_MAX)
        .await
        .expect("read the pending matches");

    let is_busy_pending = pending.iter().any(|row| row.match_id == fixture.match_busy);
    let is_missing_pending = pending.iter().any(|row| row.match_id == fixture.match_missing);

    assert!(is_busy_pending, "a match answered with 503 must stay pending");
    assert!(!is_missing_pending, "a match answered with 404 must be skipped");

    let ids = [fixture.match_busy.clone(), fixture.match_missing.clone()];

    let ids_new = store
        .mark_matches_seen(&ids, PLATFORM.as_str(), now_ms())
        .await
        .expect("read the seen matches");

    assert!(ids_new.is_empty(), "both matches must be recorded");
}
