package com.rustdatalake.fraud;

import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.CatalogLoader;

/**
 * Utility to print committed Iceberg snapshot counts and total-records metadata for
 * verification of lakehouse sinks ({@code fraud.txn}, {@code fraud.decisions}, {@code fraud.transfer}).
 */
public final class IcebergRowCounter {
    private IcebergRowCounter() {}

    public static void main(String[] args) {
        JobConfig cfg = JobConfig.fromEnvAndArgs(args);
        CatalogLoader loader = IcebergLakehouse.createCatalogLoader(cfg);
        Catalog catalog = loader.loadCatalog();
        String[] tables = args.length > 0 ? args : new String[]{"txn", "decisions", "transfer"};
        for (String name : tables) {
            TableIdentifier id = TableIdentifier.of("fraud", name);
            if (!catalog.tableExists(id)) {
                System.out.println(id + ": NOT_EXISTS");
                continue;
            }
            Table table = catalog.loadTable(id);
            Snapshot snap = table.currentSnapshot();
            if (snap == null) {
                System.out.println(id + ": snapshots=0 total_records=0");
            } else {
                String totalRecords = snap.summary().getOrDefault("total-records", "0");
                String totalFiles = snap.summary().getOrDefault("total-data-files", "0");
                System.out.println(id
                        + ": snapshot_id=" + snap.snapshotId()
                        + " total_records=" + totalRecords
                        + " total_data_files=" + totalFiles);
            }
        }
    }
}
