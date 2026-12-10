# Upstream Issue Draft: `Kimahriman/hdfs-native` — Include nameservice and NameNode addresses in HA failover logs

- **Target repository:** `Kimahriman/hdfs-native`
- **Status:** Draft ready (do not publish automatically; review by maintainer first)
- **Duplicate check (2026-12-11):** Searched open/closed issues and PRs for `failover`, `proxy.rs`, and `namenode url log`; no duplicate found. Verified on latest release `hdfs-v0.15.1` and `master` (`ca4b780a3ca9432eeb39d4a8a513bacdc8f14c66`).

---

## Title

Include nameservice and failed/next NameNode addresses in HA failover log messages

## Summary

When `NameServiceProxy::call_inner` fails over between NameNodes in an HA nameservice, it logs only `warn!("{:?}", e.error())` without identifying the nameservice, the failed NameNode `url`, or the next NameNode `url` being tried, and logs nothing when failover succeeds. In production HA migrations or multi-cluster clients this makes it impossible to tell from logs which NameNode failed or which NameNode became active.

## Environment

- `hdfs-native`: `0.15.1` (also present on `master` at `ca4b780a`)
- Platform: Linux x86_64 (4-core Intel N100, Ubuntu 22.04) and Windows x86_64
- HDFS cluster: Apache Hadoop 3.5.0, HA nameservice with `nn1` unreachable and `nn2` active

## Minimal Reproduction

Configure an HA nameservice `rdlns` in `hdfs-site.xml` with `nn1` pointing to a closed port (`127.0.0.1:28021`) and `nn2` pointing to a running NameNode (`127.0.0.1:28020`):

```rust
let client = hdfs_native::ClientBuilder::new()
    .with_url("hdfs://rdlns")
    .with_config_dir("/path/to/conf")
    .build()?;
let _ = client.get_file_info("/").await?;
```

## Expected Behavior

When `nn1` fails and the proxy fails over to `nn2`:

1. The warning includes the nameservice (if any), the failed NameNode address (`127.0.0.1:28021`), the error, and the next NameNode address (`127.0.0.1:28020`).
2. When a subsequent RPC succeeds on a different NameNode after a failover, an `info!` or `debug!` message records the new active NameNode address.

## Actual Behavior

Only the bare error is emitted at `WARN`:

```text
[WARN hdfs_native::namenode::proxy] IOError(Os { code: 111, kind: ConnectionRefused, message: "Connection refused" })
```

Neither the nameservice (`rdlns`), the failed address (`127.0.0.1:28021`), nor the target address (`127.0.0.1:28020`) appears in the log.

## Root Cause

In [`rust/hdfs-native/src/namenode/proxy.rs` L660-L689](https://github.com/Kimahriman/hdfs-native/blob/ca4b780a3ca9432eeb39d4a8a513bacdc8f14c66/rust/hdfs-native/src/namenode/proxy.rs#L660-L689) (`hdfs-v0.15.1`: L506-L528):

```rust
Err(e) => {
    match e.error() {
        // Retriable error, just try the next connection
        HdfsError::RPCError(exception, _)
        | HdfsError::FatalRPCError(exception, _)
            if Self::is_retriable(exception) => {}
        // Some other error, we will retry but log the error
        _ => warn!("{:?}", e.error()),
    }
    ...
    proxy_index = (proxy_index + 1) % self.proxy_connections.len();
}
```

`self.proxy_connections[proxy_index]` already holds both `url` and `nameservice`, so all needed context is immediately available.

## Suggested Fix

Include the nameservice (if present), current `url`, and next `url` in the failover log, and log when `failovers > 0` succeeds on the new active NameNode:

```diff
--- a/rust/hdfs-native/src/namenode/proxy.rs
+++ b/rust/hdfs-native/src/namenode/proxy.rs
@@ -660,15 +660,26 @@ impl NameServiceProxy {
                 Err(e) => {
+                    let failed = &self.proxy_connections[proxy_index];
+                    let next_index = (proxy_index + 1) % self.proxy_connections.len();
+                    let next = &self.proxy_connections[next_index];
+                    let ns = failed.nameservice.as_deref().unwrap_or(&failed.url);
                     match e.error() {
                         // Retriable error, just try the next connection
                         HdfsError::RPCError(exception, _)
                         | HdfsError::FatalRPCError(exception, _)
-                            if Self::is_retriable(exception) => {}
+                            if Self::is_retriable(exception) => {
+                            debug!(
+                                "HA failover for {ns}: {} returned retriable error, switching to {}",
+                                failed.url, next.url
+                            );
+                        }
                         // Some other error, we will retry but log the error
-                        _ => warn!("{:?}", e.error()),
+                        _ => warn!(
+                            "HA failover for {ns}: {} failed ({:?}), switching to {}",
+                            failed.url, e.error(), next.url
+                        ),
                     }
...
-                    proxy_index = (proxy_index + 1) % self.proxy_connections.len();
+                    proxy_index = next_index;
                 }
```
