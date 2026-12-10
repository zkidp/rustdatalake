//! `rdl migrate`: move Iceberg tables from a Hive Metastore + S3 stack to rustdatalake.
//!
//! The design is `docs/MIGRATION.md`. This crate implements the T27 core:
//!
//! - discovery from a Hive Metastore ([`source::HmsSource`], `hive_metastore` 0.4) or a
//!   tables file ([`source::parse_tables_file`]);
//! - the reachable file set of each table ([`inventory`]);
//! - classification and a read-only plan ([`plan::build_plan`]);
//! - identity-mapped ("same name") copying to RustFS and registration in Lakekeeper
//!   ([`run::run_plan`]).
//!
//! T28 adds read-only validation ([`validate::validate_plan`]: metadata, count and
//! sample levels, compared through the plan's path mapping), a read-only status view
//! ([`status::plan_status`]), and `--allow-alternative-schemes` for `s3a://` /
//! `s3n://` tables ([`target::TargetCatalog::enable_alternative_protocols`]).
//!
//! The source (metastore and storage) is only ever read. Target objects are never
//! overwritten: a same-key object of a different size blocks its table as
//! `target-object-conflict`.
//!
//! Extension points for later cards: [`store::SourceStore`] (T32 adds HDFS), the
//! plan's `mappings` field and per-table `action` / `mapped_metadata_location`
//! (T31 path rewriting; T28 validation reads them).
//!
//! # Test-only failure injection
//!
//! `RDL_MIGRATE_FAIL_AFTER_OBJECTS=N` makes `run` fail with
//! [`error::MigrateError::InjectedFailure`] (CLI exit code 1) right after the N-th
//! object has been copied. It exists only so integration tests can interrupt a run
//! at a known point and verify resumption; it is not documented in `--help` and must
//! not be used otherwise.

pub mod error;
pub mod filter;
pub mod hdfs;
pub mod inventory;
pub mod location;
pub mod mapping;
pub mod plan;
pub mod props;
pub mod rewrite;
pub mod run;
pub mod source;
pub mod status;
pub mod store;
pub mod target;
pub mod validate;

pub use error::{MigrateError, Result, StoreError};
pub use plan::{Plan, PlanOptions, TableStatus};
pub use run::{RunOptions, RunReport, RunStatus};

#[cfg(test)]
mod tests;
