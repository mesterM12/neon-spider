//! Per-request LLM overrides (`llmProvider`, `llmModel`, `baseUrl`) are
//! bring-your-own-key fields: the engine applies them only together with
//! `llmApiKey` (`build_byok_llm_config`). Sent alone they used to be dropped
//! silently and the server's own model answered, so every LLM-touching route
//! now refuses them with a 400, and refuses a provider the dispatcher cannot
//! route whether or not a key came with it.
//!
//! Offline: one wiremock server stands in for the page, the server's Anthropic
//! endpoint and the search backend.

use axum::http::StatusCode;
use axum_test::TestServer;
use crw_core::config::AppConfig;
use crw_server::app::create_app;
use crw_server::state::AppState;
use serde_json::{Value, json};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const SERVER_MODEL: &str = "claude-server-default";

struct Fixture {
    mock: MockServer,
    server: TestServer,
    page: String,
}

async fn fixture() -> Fixture {
    // Lets the scrape reach the loopback mock page (test-only knob).
    unsafe {
        std::env::set_var("CRW_ALLOW_LOOPBACK_FOR_TESTS", "1");
    }
    let mock = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/page"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/html")
                .set_body_string("<html><body><h1>Widget</h1><p>Price: $9</p></body></html>"),
        )
        .mount(&mock)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "content": [{
                "type": "tool_use",
                "id": "t1",
                "name": "extract_data",
                "input": { "title": "Widget" }
            }],
            "usage": { "input_tokens": 12, "output_tokens": 6 }
        })))
        .mount(&mock)
        .await;
    Mock::given(method("GET"))
        .and(path("/search"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "query": "widgets",
            "number_of_results": 1,
            "results": [{
                "url": "https://example.com/widget",
                "title": "Widget",
                "engine": "google",
                "content": "A widget",
                "score": 1.0,
                "category": "general",
                "template": "default.html"
            }],
            "answers": [],
            "corrections": [],
            "infoboxes": [],
            "suggestions": [],
            "unresponsive_engines": []
        })))
        .mount(&mock)
        .await;

    let mut config: AppConfig = toml::from_str(&format!(
        r#"
[server]
rate_limit_rps = 0

[search]
enabled = true
search_backend_url = "{uri}"
timeout_ms = 5000

[extraction.llm]
api_key = "server-key"
provider = "anthropic"
model = "{SERVER_MODEL}"
"#,
        uri = mock.uri()
    ))
    .unwrap();
    config.extraction.llm.as_mut().unwrap().base_url = Some(mock.uri());
    let server = TestServer::new(create_app(AppState::new(config).expect("AppState::new")));
    let page = format!("{}/page", mock.uri());
    Fixture { mock, server, page }
}

fn json_format() -> Value {
    json!({ "type": "object", "properties": { "title": { "type": "string" } } })
}

/// `body` merged over `base`.
fn with(base: Value, body: Value) -> Value {
    let mut out = base;
    for (k, v) in body.as_object().unwrap() {
        out[k] = v.clone();
    }
    out
}

/// Assert a 400 whose message names `needle` (and so tells the caller why).
async fn assert_rejected(f: &Fixture, route: &str, body: Value, needle: &str) {
    let r = f.server.post(route).json(&body).await;
    assert_eq!(
        r.status_code(),
        StatusCode::BAD_REQUEST,
        "{route} {body}: expected 400, got {} {}",
        r.status_code(),
        r.text()
    );
    let resp: Value = r.json();
    assert_eq!(resp["success"], json!(false), "{route}: {resp}");
    let error = resp["error"].as_str().unwrap_or_default();
    assert!(
        error.contains(needle),
        "{route}: {error:?} lacks {needle:?}"
    );
    if route.starts_with("/v1/") {
        assert_eq!(
            resp["errorCode"],
            json!("invalid_request"),
            "{route}: {resp}"
        );
    }
}

/// The Anthropic calls the mock received: `(x-api-key, model)` per call.
async fn llm_calls(mock: &MockServer) -> Vec<(String, String)> {
    mock.received_requests()
        .await
        .unwrap_or_default()
        .into_iter()
        .filter(|r| r.url.path() == "/v1/messages")
        .map(|r| {
            let key = r
                .headers
                .get("x-api-key")
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .to_string();
            let body: Value = serde_json::from_slice(&r.body).unwrap();
            (key, body["model"].as_str().unwrap_or_default().to_string())
        })
        .collect()
}

const OVERRIDE_NEEDS_KEY: &str = "only together with `llmApiKey`";
const BAD_PROVIDER: &str = "`llmProvider` must be one of";

// ── B9 repro bodies, on every scrape surface ────────────────────────────────

#[tokio::test]
async fn scrape_surfaces_reject_an_override_sent_without_llm_api_key() {
    let f = fixture().await;
    let v1 = json!({ "url": f.page, "formats": ["json"], "jsonSchema": json_format() });
    let v2 = json!({
        "url": f.page,
        "formats": [{ "type": "json", "schema": json_format() }]
    });
    for (route, base) in [
        ("/v1/scrape", &v1),
        ("/firecrawl/v1/scrape", &v1),
        ("/v2/scrape", &v2),
        ("/firecrawl/v2/scrape", &v2),
    ] {
        for overrides in [
            json!({ "llmModel": "no-such-model-xyz" }),
            json!({ "llmProvider": "anthropic", "llmModel": "no-such-model-xyz" }),
            json!({ "llmProvider": "openai" }),
            json!({ "baseUrl": "https://gateway.example/v1" }),
        ] {
            assert_rejected(&f, route, with(base.clone(), overrides), OVERRIDE_NEEDS_KEY).await;
        }
    }
    let summary = json!({ "url": f.page, "formats": ["summary"], "llmModel": "no-such-model-xyz" });
    assert_rejected(&f, "/v1/scrape", summary, "`llmModel`").await;
    assert!(
        llm_calls(&f.mock).await.is_empty(),
        "a rejected request must not reach the server's LLM"
    );
}

#[tokio::test]
async fn scrape_surfaces_reject_an_unsupported_provider_with_or_without_a_key() {
    let f = fixture().await;
    for key in [json!(null), json!("sk-byok")] {
        let v1 = json!({
            "url": f.page, "formats": ["summary"], "llmProvider": "bogus", "llmApiKey": key
        });
        let v2 = json!({
            "url": f.page, "formats": ["summary"], "llmProvider": "bogus", "llmApiKey": key
        });
        assert_rejected(&f, "/v1/scrape", v1, BAD_PROVIDER).await;
        assert_rejected(&f, "/v2/scrape", v2, BAD_PROVIDER).await;
    }
}

#[tokio::test]
async fn batch_scrape_rejects_the_template_once_upfront() {
    let f = fixture().await;
    let body = json!({
        "urls": [f.page],
        "formats": ["markdown"],
        "llmModel": "no-such-model-xyz"
    });
    assert_rejected(&f, "/v1/batch/scrape", body.clone(), OVERRIDE_NEEDS_KEY).await;
    assert_rejected(&f, "/v2/batch/scrape", body, OVERRIDE_NEEDS_KEY).await;
}

// ── search / extract / enrich ───────────────────────────────────────────────

#[tokio::test]
async fn search_rejects_overrides_without_a_key_and_unsupported_providers() {
    let f = fixture().await;
    for route in ["/v1/search", "/v2/search"] {
        let base = json!({ "query": "widgets", "limit": 1 });
        for overrides in [
            json!({ "llmModel": "no-such-model-xyz" }),
            json!({ "llmProvider": "anthropic" }),
            json!({ "baseUrl": "https://gateway.example/v1" }),
        ] {
            assert_rejected(&f, route, with(base.clone(), overrides), OVERRIDE_NEEDS_KEY).await;
        }
        let bogus = json!({ "llmProvider": "bogus", "llmApiKey": "sk-byok" });
        assert_rejected(&f, route, with(base, bogus), BAD_PROVIDER).await;
    }
}

#[tokio::test]
async fn extract_and_enrich_reject_overrides_without_a_key() {
    let f = fixture().await;
    let extract = json!({ "urls": [f.page], "prompt": "title", "llmModel": "no-such-model-xyz" });
    assert_rejected(&f, "/v1/extract", extract, OVERRIDE_NEEDS_KEY).await;
    let extract_bogus = json!({
        "urls": [f.page], "prompt": "title", "llmApiKey": "sk-byok", "llmProvider": "bogus"
    });
    assert_rejected(&f, "/v1/extract", extract_bogus, BAD_PROVIDER).await;

    let enrich = json!({
        "rows": [{ "company": "Stripe" }],
        "columns": [{ "name": "ceo" }],
        "llmProvider": "openai"
    });
    assert_rejected(&f, "/v1/enrich", enrich, OVERRIDE_NEEDS_KEY).await;
}

#[tokio::test]
async fn mcp_tools_apply_the_same_rule() {
    let f = fixture().await;
    for (tool, args) in [
        (
            "crw_scrape",
            json!({ "url": f.page, "formats": ["summary"], "llmModel": "no-such-model-xyz" }),
        ),
        (
            "crw_search",
            json!({ "query": "widgets", "llmModel": "no-such-model-xyz" }),
        ),
        (
            "crw_extract",
            json!({ "urls": [f.page], "prompt": "title", "llmModel": "no-such-model-xyz" }),
        ),
        (
            "crw_enrich",
            json!({ "rows": [{}], "columns": [{ "name": "ceo" }], "llmModel": "x" }),
        ),
    ] {
        let r: Value = f
            .server
            .post("/mcp")
            .content_type("application/json")
            .json(&json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": { "name": tool, "arguments": args }
            }))
            .await
            .json();
        assert_eq!(r["result"]["isError"], json!(true), "{tool}: {r}");
        assert!(r.to_string().contains(OVERRIDE_NEEDS_KEY), "{tool}: {r}");
    }
}

// ── what must keep working ──────────────────────────────────────────────────

#[tokio::test]
async fn no_override_still_uses_the_server_model_and_key() {
    let f = fixture().await;
    let r = f
        .server
        .post("/v1/scrape")
        .json(&json!({ "url": f.page, "formats": ["json"], "jsonSchema": json_format() }))
        .await;
    r.assert_status_ok();
    let body: Value = r.json();
    assert_eq!(body["data"]["json"]["title"], json!("Widget"), "{body}");
    assert_eq!(
        body["data"]["llmUsage"]["model"],
        json!(SERVER_MODEL),
        "{body}"
    );
    assert_eq!(
        llm_calls(&f.mock).await,
        vec![("server-key".to_string(), SERVER_MODEL.to_string())]
    );
}

#[tokio::test]
async fn byok_request_still_applies_its_provider_and_model() {
    let f = fixture().await;
    let r = f
        .server
        .post("/v1/scrape")
        .json(&json!({
            "url": f.page,
            "formats": ["json"],
            "jsonSchema": json_format(),
            "llmApiKey": "sk-byok",
            "llmProvider": "Anthropic",
            "llmModel": "byok-model"
        }))
        .await;
    r.assert_status_ok();
    let body: Value = r.json();
    assert_eq!(body["data"]["json"]["title"], json!("Widget"), "{body}");
    assert_eq!(
        body["data"]["llmUsage"]["model"],
        json!("byok-model"),
        "{body}"
    );
    assert_eq!(
        llm_calls(&f.mock).await,
        vec![("sk-byok".to_string(), "byok-model".to_string())]
    );
}

#[tokio::test]
async fn byok_search_with_provider_and_model_is_accepted() {
    let f = fixture().await;
    let r = f
        .server
        .post("/v1/search")
        .json(&json!({
            "query": "widgets",
            "limit": 1,
            "llmApiKey": "sk-byok",
            "llmProvider": "openai",
            "llmModel": "gpt-test"
        }))
        .await;
    r.assert_status_ok();
    assert_eq!(r.json::<Value>()["success"], json!(true));
}
