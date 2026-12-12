# RustFS：容器默认软限制 1024 个文件描述符时，连接耗尽后读请求报 SlowDownRead（草稿）

- **上游仓库：** `rustfs/rustfs`
- **来源任务：** T46（`docs/reports/T46.md`）
- **状态：** 草稿就绪，未发布；开发者审阅后提交。优先级低：根因主要在本项目 `deploy/compose.yaml` 没设 `ulimits`（T47 处理）。
- **查重（2026-12-12）：** 搜 "too many open files"、"os error 24"、"RLIMIT_NOFILE"、"nofile"，没有相同 issue。上游自带的 `docker-compose-simple.yml` 设了 `nofile: 65535`，`deploy/build/rustfs.service` 设了 `LimitNOFILE=1048576`；`main` 分支的 `rustfs/src/pool_reload.rs` 只在池预检里上报 `rlimit_nofile_soft/hard`，不调整、不告警。1.0.7 为最新版。

---

## Title

Raise (or warn about) a low RLIMIT_NOFILE soft limit at startup; EMFILE currently surfaces to clients as `SlowDownRead`

## Summary

Docker gives containers a soft `RLIMIT_NOFILE` of 1024 (hard 524288). RustFS 1.0.7 keeps the soft limit, so a single-drive server with a few busy clients runs out of descriptors. `accept()` then fails in a tight loop (the log grew to 2.8 GB in about 10 minutes) and object reads fail; clients get `503 SlowDownRead` ("Resource requested is unreadable, please reduce your request rate") or `500 InternalError`, which points at request rate rather than the descriptor limit. Nothing is written to stdout, so `docker logs` shows no hint.

## Environment

- `rustfs/rustfs:1.0.7@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c`, single drive (`RUSTFS_VOLUMES=/data`), Docker 29 with the containerd image store, no `ulimits` in compose
- Clients: RisingWave v3.1.2 (Hummock state store + Iceberg sinks), Spark, iceberg-rust; 4 vCPU, 16 GB, Ubuntu 26.10

## Reproduction

1. `docker run` RustFS without `--ulimit nofile=...` (or compose without `ulimits`).
2. Open more than ~1000 concurrent keep-alive connections (in our case RisingWave ingesting 11 M change events).
3. Observe `/proc/<pid>/limits` = `Max open files 1024 524288` and `ls /proc/<pid>/fd | wc -l` = 1024, 1012 of them sockets.

## Expected behaviour

Either raise the soft limit to the hard limit at startup (what Go programs such as MinIO get from the Go 1.19+ runtime), or log a clear warning at startup when the soft limit is below a recommended value, and report descriptor exhaustion as such (e.g. `503 SlowDown` with an `x-rustfs-error-cause: too_many_open_files`) instead of a read-quorum style `SlowDownRead`.

## Actual behaviour

Log file `/logs/rustfs.log` (inside the container, `RUSTFS_OBS_LOG_DIRECTORY=/logs`) fills with

```
{"level":"ERROR","message":"HTTP accept loop state changed","state":"accept_failed","error":"No file descriptors available (os error 24)","target":"rustfs::server::http","filename":"rustfs/src/server/http.rs","line_number":2700}
```

while clients see

```
S3Error { code: "SlowDownRead", message: "Resource requested is unreadable, please reduce your request rate" }   (HTTP 503)
S3Error { code: "InternalError", message: "We encountered an internal error, please try again." }                 (HTTP 500)
```

RisingWave's compute node then panicked (`src/storage/src/hummock/store/version.rs:452`) after its state-store sync failed.

## Suspected cause

- No soft-limit raise at startup (no `setrlimit` call in 1.0.7).
- `rustfs/src/error.rs:226` `is_object_read_unavailable` maps `ErasureReadQuorum` / `InsufficientReadQuorum` / `PartMissingOrCorrupt` to `SlowDownRead`; on a single drive an `EMFILE` while opening the part file seems to end up there.

## Suggested fix

At startup, `getrlimit(NOFILE)` and raise the soft limit to the hard limit (capped, e.g. 1,048,576); log the resulting value, and warn if it is still below ~4096. Optionally map `TooManyOpenFiles` explicitly on the GET path.
