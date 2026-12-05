# TPC-H SF1 Reference Answers

## Why answer files are not committed to this repository

The reference answers (`q1.out` through `q22.out`, Scale Factor 1 with default validation parameters) originate from the official TPC-H benchmark kit published by the Transaction Processing Performance Council (TPC). Under the TPC End User License Agreement (EULA v2.2, Clause 4a), redistributing TPC kit materials inside an Apache-2.0 repository is restricted.

To respect TPC licensing while keeping automated verification reproducible, `rustdatalake` does **not** commit `q1.out`..`q22.out` to Git. Instead, `rdl-bench` checks `RDL_TPCH_ANSWERS_DIR` (or downloads into the gitignored cache directory `target/tpch-sf1-answers/` at test runtime) and verifies every file against its pinned SHA-256 digest in [`sha256sums.txt`](sha256sums.txt).

## Option 1: Use the official TPC-H kit (recommended for offline / audited runs)

1. Download the official TPC-H Tools kit from [tpc.org](https://www.tpc.org/tpc_documents_current_versions/current_specifications5.asp?param=tpc-h.htm) (requires accepting the TPC EULA).
2. Extract the archive and locate `dbgen/answers/q1.out` .. `dbgen/answers/q22.out`.
3. Optionally verify checksums:
   ```sh
   (cd /path/to/dbgen/answers && sha256sum -c /path/to/repo/bench/queries/tpch/answers/sha256sums.txt)
   ```
4. Point `RDL_TPCH_ANSWERS_DIR` to that directory before running tests:
   ```sh
   export RDL_TPCH_ANSWERS_DIR=/path/to/dbgen/answers
   ```

## Option 2: Automatic runtime fetch (default in `it_tpch`)

If `RDL_TPCH_ANSWERS_DIR` is not set or does not contain a required `q<N>.out` file, `rdl_bench::tpch::ensure_sf1_answer` downloads the unmodified official `q1.out`..`q22.out` files from a pinned public mirror and verifies every file's SHA-256 before saving it to `target/tpch-sf1-answers/`:

- **Pinned mirror:** `https://github.com/gregrahn/tpch-kit` at commit `852ad0a5ee31ebefeed884cea4188781dd9613a3` (`dbgen/answers/q1.out`..`q22.out`).
- **Cross-check:** All 22 files were verified byte-for-byte identical (identical SHA-256 digests) to `https://github.com/electrum/tpch-dbgen` at commit `32f1c1b92d1664dba542e927d23d86ffa57aa253` (`answers/q1.out`..`q22.out`).
- **License notice:** Upstream TPC-H kit files remain governed by the TPC EULA (`EULA.txt` in `tpch-kit`). Downloaded files are cached under gitignored `target/` and are never checked into this repository.

## Pinned SHA-256 Checksums

| File | SHA-256 |
| --- | --- |
| `q1.out` | `c18b302bf55f65689cb40e913d6b9012b7f6e3aab6fc39d822d0e2fde76b755f` |
| `q2.out` | `385e1827e6cbfaa9a0f216b548318da3cb86366696ab4d04bf5613254d049c8e` |
| `q3.out` | `8f0deaf7ad64fce98690a4746eb2c3ceff685ef5261c42638dee278a0273636a` |
| `q4.out` | `9a6c7dbfde7735463a1754c74494512dbd82040b40c65c5e08cb72731fac5de7` |
| `q5.out` | `cece8d81d49afd0119d67ff660544b424bd42fa612c4b1898b8fd15f9c29d3b5` |
| `q6.out` | `6cc3339ec5d9cc56fdf065558198d155614be431430db287b5171181dbe8d421` |
| `q7.out` | `41479ba396043febb0b2dce30579a81283f37ce8bfbad13773c66b89df789923` |
| `q8.out` | `8ee824a1c815afa8c57c649b277f8d388addb6ebceae3525c7add656e0918d6b` |
| `q9.out` | `242826901c545cfc6161cf6e02d5d88a7a430b8d9d31b40bac27dca14c169c5b` |
| `q10.out` | `8643429e94f671d209b0c561badd1ceed9a780a6a660c540cfb9c6ebb39d3c6b` |
| `q11.out` | `8dbb2f94a08f2da3a14db285d3758e8e7c80e84fbf6f38ef1a5b3c205b3dacaa` |
| `q12.out` | `b7c772212560cb806e07157d6e0fb46fe9ac669751399cdec27419ee4c398cb2` |
| `q13.out` | `4ad5e4b4700e6e01265410454274087bdb22866f0c9771516fdc89bffd405d53` |
| `q14.out` | `bd0881a259dbeca75a9301a6c92a1f0a70bfe05ea1cb0338554b7e81fec99df9` |
| `q15.out` | `fa9dab76333a44220a16cf8eb29df81f0d410db45cadd18993f13e065a931c5f` |
| `q16.out` | `7383ca86835260642be24fcdfa837caa4a2125ffbbe6ce5423a018a2d6988414` |
| `q17.out` | `0615cacfca30fa9b776f9532b5ef5db59802862c0da515fd18698e9358789d05` |
| `q18.out` | `912d23bce84788cf6469d16b78960e9ac7db7140d84871b64ba2066b2cbe494b` |
| `q19.out` | `5d2b2585062e702ab07830266485ddb86c6ff0a0bafe0e696e9ef0f2548caee9` |
| `q20.out` | `267dd0be25c4e8b2a2d86e3207121f7628ac3f5393583d70a0a426c085228e37` |
| `q21.out` | `ef3ce2599b5d854bfb8c678d97f68d77ad5fc1e3d9525aa79b89dcd503d5cbaa` |
| `q22.out` | `8918bc1e88029593f9c67e63ed5b48e45d19f2e2eef4701f250ea47d7f5a89f4` |
