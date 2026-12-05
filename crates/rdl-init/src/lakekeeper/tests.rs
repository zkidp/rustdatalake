use reqwest::Client;
use serde_json::{Value, json};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{body_json, method, path},
};

use super::*;

const WAREHOUSE_ID: &str = "3f88bdb0-0f33-42af-9895-1245b536e83d";
const WAREHOUSE_PATH: &str = "/management/v1/warehouse";
const BOOTSTRAP_PATH: &str = "/management/v1/bootstrap";

fn desired() -> CreateWarehouseRequest<'static> {
    CreateWarehouseRequest {
        warehouse_name: "lake",
        storage_profile: StorageProfile::s3("http://rustfs:9000"),
        storage_credential: StorageCredential {
            kind: CredentialType {
                storage_type: "s3".into(),
                credential_type: "access-key".into(),
            },
            aws_access_key_id: "<access-key>",
            aws_secret_access_key: "<secret-key>",
        },
        delete_profile: DeleteProfile {
            kind: "hard".into(),
        },
    }
}

fn configured_warehouse() -> Value {
    let request = desired();
    json!({
        "warehouse-id": WAREHOUSE_ID,
        "name": request.warehouse_name,
        "storage-profile": request.storage_profile,
        "storage-credential-type": request.storage_credential.kind,
        "delete-profile": request.delete_profile,
    })
}

async fn mock_empty_list(server: &MockServer) {
    Mock::given(method("GET"))
        .and(path(WAREHOUSE_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "warehouses": [] })))
        .expect(1)
        .mount(server)
        .await;
}

#[tokio::test]
async fn warehouse_201_is_created() {
    let server = MockServer::start().await;
    mock_empty_list(&server).await;
    Mock::given(method("POST"))
        .and(path(WAREHOUSE_PATH))
        .and(body_json(serde_json::to_value(desired()).unwrap()))
        .respond_with(ResponseTemplate::new(201).set_body_json(configured_warehouse()))
        .expect(1)
        .mount(&server)
        .await;
    let url = Url::parse(&server.uri()).unwrap();
    let http = Client::new();
    assert_eq!(
        Lakekeeper::new(&http, &url)
            .ensure_warehouse("lake", &desired())
            .await
            .unwrap(),
        StepOutcome::Created
    );
}

#[tokio::test]
async fn bootstrap_409_is_already_exists() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(BOOTSTRAP_PATH))
        .and(body_json(json!({ "accept-terms-of-use": true })))
        .respond_with(ResponseTemplate::new(409))
        .expect(1)
        .mount(&server)
        .await;
    let url = Url::parse(&server.uri()).unwrap();
    let http = Client::new();
    assert_eq!(
        Lakekeeper::new(&http, &url).bootstrap().await.unwrap(),
        StepOutcome::AlreadyExists
    );
}

#[tokio::test]
async fn bootstrap_400_requires_the_already_bootstrapped_type() {
    for (kind, expect_success) in [(BOOTSTRAPPED, true), ("InvalidBootstrapRequest", false)] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(BOOTSTRAP_PATH))
            .respond_with(
                ResponseTemplate::new(400).set_body_json(json!({ "error": { "type": kind } })),
            )
            .expect(1)
            .mount(&server)
            .await;
        let url = Url::parse(&server.uri()).unwrap();
        let http = Client::new();
        let result = Lakekeeper::new(&http, &url).bootstrap().await;
        if expect_success {
            assert_eq!(result.unwrap(), StepOutcome::AlreadyExists);
        } else {
            assert!(matches!(
                result,
                Err(InitError::Api {
                    status: StatusCode::BAD_REQUEST,
                    ..
                })
            ));
        }
    }
}

#[tokio::test]
async fn warehouse_differences_are_reported_without_writing() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(WAREHOUSE_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "warehouses": [{ "name": "lake", "warehouse-id": WAREHOUSE_ID }],
        })))
        .expect(1)
        .mount(&server)
        .await;
    let mut changed = configured_warehouse();
    changed["storage-profile"]["endpoint"] = json!("http://different:9000");
    changed["storage-profile"]["path-style-access"] = json!(false);
    Mock::given(method("GET"))
        .and(path(format!("{WAREHOUSE_PATH}/{WAREHOUSE_ID}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(changed))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&server)
        .await;
    let url = Url::parse(&server.uri()).unwrap();
    let http = Client::new();
    let error = Lakekeeper::new(&http, &url)
        .ensure_warehouse("lake", &desired())
        .await
        .unwrap_err();
    assert!(
        matches!(error, InitError::WarehouseMismatch(fields) if fields == "endpoint, path-style-access")
    );
}
