use std::{
    fs,
    path::{Path, PathBuf},
    time::Duration,
};

use sha2::{Digest, Sha256};

use crate::{
    BenchError,
    compare::{ColumnType, OrderMode},
};

/// Maximum wall-clock duration allowed per TPC-H query (T08 / DESIGN.md).
pub const QUERY_TIMEOUT: Duration = Duration::from_secs(600);

/// Pinned public mirror repository carrying unmodified official TPC-H SF1 `q1.out`..`q22.out`.
pub const ANSWERS_MIRROR_REPO: &str = "gregrahn/tpch-kit";

/// Pinned commit SHA in [`ANSWERS_MIRROR_REPO`] (verified byte-for-byte identical to
/// `electrum/tpch-dbgen@32f1c1b92d1664dba542e927d23d86ffa57aa253`).
pub const ANSWERS_MIRROR_COMMIT: &str = "852ad0a5ee31ebefeed884cea4188781dd9613a3";

const ANSWERS_MIRROR_BASE_URL: &str = "https://raw.githubusercontent.com/gregrahn/tpch-kit/852ad0a5ee31ebefeed884cea4188781dd9613a3/dbgen/answers";

/// Metadata for one of the 22 standard TPC-H queries.
#[derive(Clone, Copy, Debug)]
pub struct TpchQuery {
    pub id: u8,
    pub name: &'static str,
    pub sql_filename: &'static str,
    pub answer_filename: &'static str,
    pub order: OrderMode,
    pub columns: &'static [ColumnType],
    pub sf1_answer_sha256: &'static str,
}

impl TpchQuery {
    pub fn answer_mirror_url(&self) -> String {
        format!("{ANSWERS_MIRROR_BASE_URL}/{}", self.answer_filename)
    }
}

use ColumnType::{Date, Integer, Numeric, Text};
use OrderMode::{Ordered, Unordered};

pub const TPCH_QUERIES: [TpchQuery; 22] = [
    TpchQuery {
        id: 1,
        name: "q01",
        sql_filename: "q01.sql",
        answer_filename: "q1.out",
        order: Ordered,
        columns: &[
            Text, Text, Numeric, Numeric, Numeric, Numeric, Numeric, Numeric, Numeric, Integer,
        ],
        sf1_answer_sha256: "c18b302bf55f65689cb40e913d6b9012b7f6e3aab6fc39d822d0e2fde76b755f",
    },
    TpchQuery {
        id: 2,
        name: "q02",
        sql_filename: "q02.sql",
        answer_filename: "q2.out",
        order: Ordered,
        columns: &[Numeric, Text, Text, Integer, Text, Text, Text, Text],
        sf1_answer_sha256: "385e1827e6cbfaa9a0f216b548318da3cb86366696ab4d04bf5613254d049c8e",
    },
    TpchQuery {
        id: 3,
        name: "q03",
        sql_filename: "q03.sql",
        answer_filename: "q3.out",
        order: Ordered,
        columns: &[Integer, Numeric, Date, Integer],
        sf1_answer_sha256: "8f0deaf7ad64fce98690a4746eb2c3ceff685ef5261c42638dee278a0273636a",
    },
    TpchQuery {
        id: 4,
        name: "q04",
        sql_filename: "q04.sql",
        answer_filename: "q4.out",
        order: Ordered,
        columns: &[Text, Integer],
        sf1_answer_sha256: "9a6c7dbfde7735463a1754c74494512dbd82040b40c65c5e08cb72731fac5de7",
    },
    TpchQuery {
        id: 5,
        name: "q05",
        sql_filename: "q05.sql",
        answer_filename: "q5.out",
        order: Ordered,
        columns: &[Text, Numeric],
        sf1_answer_sha256: "cece8d81d49afd0119d67ff660544b424bd42fa612c4b1898b8fd15f9c29d3b5",
    },
    TpchQuery {
        id: 6,
        name: "q06",
        sql_filename: "q06.sql",
        answer_filename: "q6.out",
        order: Unordered,
        columns: &[Numeric],
        sf1_answer_sha256: "6cc3339ec5d9cc56fdf065558198d155614be431430db287b5171181dbe8d421",
    },
    TpchQuery {
        id: 7,
        name: "q07",
        sql_filename: "q07.sql",
        answer_filename: "q7.out",
        order: Ordered,
        columns: &[Text, Text, Integer, Numeric],
        sf1_answer_sha256: "41479ba396043febb0b2dce30579a81283f37ce8bfbad13773c66b89df789923",
    },
    TpchQuery {
        id: 8,
        name: "q08",
        sql_filename: "q08.sql",
        answer_filename: "q8.out",
        order: Ordered,
        columns: &[Integer, Numeric],
        sf1_answer_sha256: "8ee824a1c815afa8c57c649b277f8d388addb6ebceae3525c7add656e0918d6b",
    },
    TpchQuery {
        id: 9,
        name: "q09",
        sql_filename: "q09.sql",
        answer_filename: "q9.out",
        order: Ordered,
        columns: &[Text, Integer, Numeric],
        sf1_answer_sha256: "242826901c545cfc6161cf6e02d5d88a7a430b8d9d31b40bac27dca14c169c5b",
    },
    TpchQuery {
        id: 10,
        name: "q10",
        sql_filename: "q10.sql",
        answer_filename: "q10.out",
        order: Ordered,
        columns: &[Integer, Text, Numeric, Numeric, Text, Text, Text, Text],
        sf1_answer_sha256: "8643429e94f671d209b0c561badd1ceed9a780a6a660c540cfb9c6ebb39d3c6b",
    },
    TpchQuery {
        id: 11,
        name: "q11",
        sql_filename: "q11.sql",
        answer_filename: "q11.out",
        order: Ordered,
        columns: &[Integer, Numeric],
        sf1_answer_sha256: "8dbb2f94a08f2da3a14db285d3758e8e7c80e84fbf6f38ef1a5b3c205b3dacaa",
    },
    TpchQuery {
        id: 12,
        name: "q12",
        sql_filename: "q12.sql",
        answer_filename: "q12.out",
        order: Ordered,
        columns: &[Text, Integer, Integer],
        sf1_answer_sha256: "b7c772212560cb806e07157d6e0fb46fe9ac669751399cdec27419ee4c398cb2",
    },
    TpchQuery {
        id: 13,
        name: "q13",
        sql_filename: "q13.sql",
        answer_filename: "q13.out",
        order: Ordered,
        columns: &[Integer, Integer],
        sf1_answer_sha256: "4ad5e4b4700e6e01265410454274087bdb22866f0c9771516fdc89bffd405d53",
    },
    TpchQuery {
        id: 14,
        name: "q14",
        sql_filename: "q14.sql",
        answer_filename: "q14.out",
        order: Unordered,
        columns: &[Numeric],
        sf1_answer_sha256: "bd0881a259dbeca75a9301a6c92a1f0a70bfe05ea1cb0338554b7e81fec99df9",
    },
    TpchQuery {
        id: 15,
        name: "q15",
        sql_filename: "q15.sql",
        answer_filename: "q15.out",
        order: Ordered,
        columns: &[Integer, Text, Text, Text, Numeric],
        sf1_answer_sha256: "fa9dab76333a44220a16cf8eb29df81f0d410db45cadd18993f13e065a931c5f",
    },
    TpchQuery {
        id: 16,
        name: "q16",
        sql_filename: "q16.sql",
        answer_filename: "q16.out",
        order: Ordered,
        columns: &[Text, Text, Integer, Integer],
        sf1_answer_sha256: "7383ca86835260642be24fcdfa837caa4a2125ffbbe6ce5423a018a2d6988414",
    },
    TpchQuery {
        id: 17,
        name: "q17",
        sql_filename: "q17.sql",
        answer_filename: "q17.out",
        order: Unordered,
        columns: &[Numeric],
        sf1_answer_sha256: "0615cacfca30fa9b776f9532b5ef5db59802862c0da515fd18698e9358789d05",
    },
    TpchQuery {
        id: 18,
        name: "q18",
        sql_filename: "q18.sql",
        answer_filename: "q18.out",
        order: Ordered,
        columns: &[Text, Integer, Integer, Date, Numeric, Numeric],
        sf1_answer_sha256: "912d23bce84788cf6469d16b78960e9ac7db7140d84871b64ba2066b2cbe494b",
    },
    TpchQuery {
        id: 19,
        name: "q19",
        sql_filename: "q19.sql",
        answer_filename: "q19.out",
        order: Unordered,
        columns: &[Numeric],
        sf1_answer_sha256: "5d2b2585062e702ab07830266485ddb86c6ff0a0bafe0e696e9ef0f2548caee9",
    },
    TpchQuery {
        id: 20,
        name: "q20",
        sql_filename: "q20.sql",
        answer_filename: "q20.out",
        order: Ordered,
        columns: &[Text, Text],
        sf1_answer_sha256: "267dd0be25c4e8b2a2d86e3207121f7628ac3f5393583d70a0a426c085228e37",
    },
    TpchQuery {
        id: 21,
        name: "q21",
        sql_filename: "q21.sql",
        answer_filename: "q21.out",
        order: Ordered,
        columns: &[Text, Integer],
        sf1_answer_sha256: "ef3ce2599b5d854bfb8c678d97f68d77ad5fc1e3d9525aa79b89dcd503d5cbaa",
    },
    TpchQuery {
        id: 22,
        name: "q22",
        sql_filename: "q22.sql",
        answer_filename: "q22.out",
        order: Ordered,
        columns: &[Text, Integer, Numeric],
        sf1_answer_sha256: "8918bc1e88029593f9c67e63ed5b48e45d19f2e2eef4701f250ea47d7f5a89f4",
    },
];

pub fn query_by_id(id: u8) -> Result<&'static TpchQuery, BenchError> {
    if (1..=22).contains(&id) {
        Ok(&TPCH_QUERIES[usize::from(id - 1)])
    } else {
        Err(BenchError::UnknownQuery(id))
    }
}

/// Resolve the SF1 answers directory: `RDL_TPCH_ANSWERS_DIR` if set and non-empty,
/// otherwise `<repo_root>/target/tpch-sf1-answers`.
pub fn default_answers_dir(repo_root: &Path) -> PathBuf {
    if let Some(dir) = std::env::var_os("RDL_TPCH_ANSWERS_DIR")
        && !dir.is_empty()
    {
        return PathBuf::from(dir);
    }
    repo_root.join("target").join("tpch-sf1-answers")
}

/// Read the SQL text for a TPC-H query from `queries_dir` (e.g. `bench/queries/tpch`).
pub fn load_query_sql(queries_dir: &Path, query: &TpchQuery) -> Result<String, BenchError> {
    let path = queries_dir.join(query.sql_filename);
    fs::read_to_string(&path).map_err(|source| BenchError::Io { path, source })
}

/// Verify raw bytes against an expected lowercase hex SHA-256 digest.
pub fn verify_sha256(bytes: &[u8], expected_hex: &str, file: &str) -> Result<(), BenchError> {
    let actual = hex::encode(Sha256::digest(bytes));
    if actual.eq_ignore_ascii_case(expected_hex) {
        Ok(())
    } else {
        Err(BenchError::ChecksumMismatch {
            file: file.to_owned(),
            expected: expected_hex.to_owned(),
            actual,
        })
    }
}

/// Read a local SF1 reference answer file and verify its pinned SHA-256 digest.
pub fn load_verified_answer_file(path: &Path, query: &TpchQuery) -> Result<String, BenchError> {
    let bytes = fs::read(path).map_err(|source| BenchError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    verify_sha256(&bytes, query.sf1_answer_sha256, query.answer_filename)?;
    String::from_utf8(bytes).map_err(|source| BenchError::Utf8 {
        path: path.to_path_buf(),
        source,
    })
}

/// Ensure the official SF1 answer file for `query` exists in `answers_dir`, downloading it from
/// the pinned mirror if missing, and always verifying its SHA-256 checksum.
pub async fn ensure_sf1_answer(
    answers_dir: &Path,
    query: &TpchQuery,
) -> Result<String, BenchError> {
    let path = answers_dir.join(query.answer_filename);
    if path.is_file() {
        return load_verified_answer_file(&path, query);
    }

    let url = query.answer_mirror_url();
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .map_err(|source| BenchError::Http { url, source })?;
    ensure_sf1_answer_with_client(&client, answers_dir, query).await
}

/// Same as [`ensure_sf1_answer`], reusing a caller-supplied [`reqwest::Client`].
pub async fn ensure_sf1_answer_with_client(
    client: &reqwest::Client,
    answers_dir: &Path,
    query: &TpchQuery,
) -> Result<String, BenchError> {
    let path = answers_dir.join(query.answer_filename);
    if path.is_file() {
        return load_verified_answer_file(&path, query);
    }

    let url = query.answer_mirror_url();
    let response = client
        .get(&url)
        .send()
        .await
        .map_err(|source| BenchError::Http {
            url: url.clone(),
            source,
        })?;
    let status = response.status();
    if !status.is_success() {
        return Err(BenchError::HttpStatus { url, status });
    }
    let bytes = response.bytes().await.map_err(|source| BenchError::Http {
        url: url.clone(),
        source,
    })?;
    verify_sha256(&bytes, query.sf1_answer_sha256, query.answer_filename)?;

    fs::create_dir_all(answers_dir).map_err(|source| BenchError::Io {
        path: answers_dir.to_path_buf(),
        source,
    })?;
    let tmp_path = answers_dir.join(format!(
        "{}.{}.tmp",
        query.answer_filename,
        std::process::id()
    ));
    fs::write(&tmp_path, &bytes).map_err(|source| BenchError::Io {
        path: tmp_path.clone(),
        source,
    })?;
    fs::rename(&tmp_path, &path).map_err(|source| BenchError::Io {
        path: path.clone(),
        source,
    })?;

    String::from_utf8(bytes.to_vec()).map_err(|source| BenchError::Utf8 { path, source })
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    #[test]
    fn all_22_query_files_and_sha256_manifest_match() -> Result<(), BenchError> {
        let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let queries_dir = repo.join("bench/queries/tpch");
        let sha_manifest =
            fs::read_to_string(queries_dir.join("answers/sha256sums.txt")).map_err(|source| {
                BenchError::Io {
                    path: queries_dir.join("answers/sha256sums.txt"),
                    source,
                }
            })?;

        for (idx, query) in TPCH_QUERIES.iter().enumerate() {
            assert_eq!(query.id as usize, idx + 1);
            assert_eq!(query_by_id(query.id)?.name, query.name);
            let sql = load_query_sql(&queries_dir, query)?;
            assert!(
                sql.contains("Source: TPC-H Specification v3.0.1"),
                "missing provenance header in {}",
                query.sql_filename
            );
            assert!(
                sql.contains("Dialect adaptation:"),
                "missing dialect adaptation note in {}",
                query.sql_filename
            );
            let expected_line = format!("{}  {}", query.sf1_answer_sha256, query.answer_filename);
            assert!(
                sha_manifest.lines().any(|line| line == expected_line),
                "sha256sums.txt missing line: {expected_line}"
            );
        }
        assert!(matches!(query_by_id(0), Err(BenchError::UnknownQuery(0))));
        assert!(matches!(query_by_id(23), Err(BenchError::UnknownQuery(23))));
        Ok(())
    }

    #[test]
    fn verify_sha256_detects_tampering() {
        let good = b"hello tpch";
        let digest = hex::encode(Sha256::digest(good));
        assert!(verify_sha256(good, &digest, "q1.out").is_ok());
        assert!(matches!(
            verify_sha256(b"tampered", &digest, "q1.out"),
            Err(BenchError::ChecksumMismatch { .. })
        ));
    }

    #[test]
    fn load_verified_answer_file_rejects_bad_digest() -> Result<(), BenchError> {
        let dir = tempfile::tempdir().map_err(|source| BenchError::Io {
            path: PathBuf::from("<tempdir>"),
            source,
        })?;
        let bad = dir.path().join("q6.out");
        fs::write(&bad, b"revenue\n123.45\n").map_err(|source| BenchError::Io {
            path: bad.clone(),
            source,
        })?;
        let q6 = query_by_id(6)?;
        assert!(matches!(
            load_verified_answer_file(&bad, q6),
            Err(BenchError::ChecksumMismatch { .. })
        ));
        Ok(())
    }
}
