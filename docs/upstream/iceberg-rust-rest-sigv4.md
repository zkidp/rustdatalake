# Follow-up Comment Draft: `apache/iceberg-rust#1236` (REST Catalog AWS SigV4 Support)

> **Status:** Draft only — do NOT post automatically. For developer review before posting to [apache/iceberg-rust#1236](https://github.com/apache/iceberg-rust/issues/1236) (and tracking PRs [#3092](https://github.com/apache/iceberg-rust/pull/3092) and [#2660](https://github.com/apache/iceberg-rust/pull/2660)).
> **Deduplication check date:** 2026-12-10.
>
> **Upstream state:**
> - Open tracking issues: [#1236](https://github.com/apache/iceberg-rust/issues/1236) (`REST catalog: support AWS sigV4`), [#2704](https://github.com/apache/iceberg-rust/issues/2704).
> - Merged prerequisites on `main`: [#2838](https://github.com/apache/iceberg-rust/pull/2838) (`AuthManager`/`AuthSession` + `with_auth_manager`, shipped in `v0.11.0`) and [#3082](https://github.com/apache/iceberg-rust/pull/3082) (`SigV4Signer` with `aws-sigv4` behind `sigv4` feature, merged 2026-10-09 on `main` after the `v0.11.0` branch point).
> - Open follow-up PRs: [#3092](https://github.com/apache/iceberg-rust/pull/3092) (`SigV4AuthManager`/`SigV4Session`, approved by `@CTTY`, awaiting re-review from `@laskoviymishka` as of 2026-12-08) and [#2660](https://github.com/apache/iceberg-rust/pull/2660) (`rest.auth.type=sigv4` / `rest.sigv4-enabled` catalog property wiring, stacked on `#3092`).

---

## Draft Comment for `apache/iceberg-rust#1236`

Adding another concrete downstream use case supporting [#3092](https://github.com/apache/iceberg-rust/pull/3092) and [#2660](https://github.com/apache/iceberg-rust/pull/2660).

We use `iceberg-catalog-rest = "0.11.0"` with `iceberg-datafusion = "0.11.0"` and `iceberg-storage-opendal = "0.11.0"` in a Rust CLI (`rustdatalake`) that connects to external Iceberg REST catalogs:

- Catalogs using OAuth2 client credentials or bearer tokens (Apache Polaris / Snowflake Open Catalog / Databricks Unity Catalog) work out of the box on `0.11.0`.
- Connecting to **AWS Glue Data Catalog** (`https://glue.<region>.amazonaws.com/iceberg`, signing name `glue`) and **AWS S3 Tables** (`https://s3tables.<region>.amazonaws.com/iceberg`, signing name `s3tables`) requires SigV4 request signing.

In `0.11.0`, the `AuthManager` / `AuthSession` traits and `RestCatalogBuilder::with_auth_manager` (from #2838) are already public and expose `HttpRequest::method()`, `url_str()`, `headers_mut()`, and `body()`, which makes an external wrapper possible in theory. However, two gaps in `0.11.0` make native upstream support (#3082 + #3092 + #2660) strongly preferable to re-implementing signing downstream:

1. **Header ordering in `HttpClient::query_catalog` (`crates/catalog/rest/src/client.rs`):** in `0.11.0`, `extra_headers` are re-applied via `request.headers_mut().extend(self.extra_headers.clone())` *after* `self.auth_session.authenticate(&mut request)`. PR #3092 fixes this by applying configured headers before authentication for signing sessions so signed headers match what is transmitted on the wire.
2. **Redirect safety & Java parity:** PR #3082 already implements the Java-compatible `x-amz-content-sha256` handling, unsigned-header exclusion list, `Original-Authorization` delegation, and query `+` normalization, and #3092 disables HTTP redirects on the default client for signing managers. Reproducing all of those nuances in every downstream client is error-prone.

Having #3092 and #2660 land and ship in the next crates.io release (supporting both `rest.auth.type=sigv4` and legacy `rest.sigv4-enabled=true` with `rest.signing-name` and `rest.signing-region`, plus default AWS credential/region chain resolution) would let downstream Rust engines connect to Glue and S3 Tables purely via standard Iceberg catalog properties.
