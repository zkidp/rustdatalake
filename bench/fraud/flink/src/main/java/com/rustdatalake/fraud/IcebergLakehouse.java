package com.rustdatalake.fraud;

import com.rustdatalake.fraud.Events.Decision;
import com.rustdatalake.fraud.Events.Transfer;
import com.rustdatalake.fraud.Events.Txn;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.IcebergSink;
import org.apache.iceberg.types.Types;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Sets up the HMS-managed Iceberg catalog/tables on MinIO (S3FileIO) and attaches
 * Flink 2.x {@link IcebergSink} instances for audit lakehouse persistence:
 * {@code fraud.txn} and {@code fraud.decisions} (W1) and {@code fraud.transfer} (W2).
 */
public final class IcebergLakehouse {
    private static final String NAMESPACE = "fraud";

    private IcebergLakehouse() {}

    public static CatalogLoader createCatalogLoader(JobConfig cfg) {
        Configuration hadoopConf = new Configuration();
        hadoopConf.set("hive.metastore.uris", cfg.hmsUri);

        Map<String, String> props = new HashMap<>();
        props.put("uri", cfg.hmsUri);
        props.put("warehouse", cfg.warehouse);
        props.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
        props.put("s3.endpoint", cfg.s3Endpoint);
        props.put("s3.path-style-access", "true");
        props.put("client.region", "us-east-1");
        return CatalogLoader.hive("hms", hadoopConf, props);
    }

    private static void ensureTable(CatalogLoader loader, TableIdentifier id, Schema schema) {
        Catalog catalog = loader.loadCatalog();
        if (catalog instanceof SupportsNamespaces ns) {
            Namespace n = id.namespace();
            if (!ns.namespaceExists(n)) {
                try {
                    ns.createNamespace(n);
                } catch (AlreadyExistsException ignored) {
                    // idempotent
                }
            }
        }
        if (!catalog.tableExists(id)) {
            try {
                catalog.createTable(id, schema);
            } catch (AlreadyExistsException ignored) {
                // idempotent
            }
        }
    }

    public static void attachTxnSink(JobConfig cfg, DataStream<Txn> txnStream) {
        CatalogLoader loader = createCatalogLoader(cfg);
        TableIdentifier id = TableIdentifier.of(NAMESPACE, "txn");
        Schema schema = new Schema(
                Types.NestedField.required(1, "txn_id", Types.LongType.get()),
                Types.NestedField.required(2, "event_time", Types.LongType.get()),
                Types.NestedField.required(3, "account_id", Types.LongType.get()),
                Types.NestedField.required(4, "merchant_id", Types.LongType.get()),
                Types.NestedField.optional(5, "category", Types.StringType.get()),
                Types.NestedField.required(6, "amount_cents", Types.LongType.get()),
                Types.NestedField.required(7, "city_id", Types.LongType.get()),
                Types.NestedField.required(8, "device_id", Types.LongType.get()),
                Types.NestedField.optional(9, "channel", Types.StringType.get()));
        ensureTable(loader, id, schema);

        DataStream<RowData> rows = txnStream
                .map(t -> {
                    GenericRowData row = new GenericRowData(9);
                    row.setField(0, t.txn_id);
                    row.setField(1, t.event_time);
                    row.setField(2, t.account_id);
                    row.setField(3, t.merchant_id);
                    row.setField(4, StringData.fromString(t.category == null ? "" : t.category));
                    row.setField(5, t.amount_cents);
                    row.setField(6, t.city_id);
                    row.setField(7, t.device_id);
                    row.setField(8, StringData.fromString(t.channel == null ? "" : t.channel));
                    return (RowData) row;
                })
                .name("txn-to-rowdata");

        TableLoader tableLoader = TableLoader.fromCatalog(loader, id);
        IcebergSink.forRowData(rows)
                .tableLoader(tableLoader)
                .uidPrefix("iceberg-txn")
                .append();
    }

    public static void attachDecisionsSink(JobConfig cfg, DataStream<Decision> decisionStream) {
        CatalogLoader loader = createCatalogLoader(cfg);
        TableIdentifier id = TableIdentifier.of(NAMESPACE, "decisions");
        Schema schema = new Schema(
                Types.NestedField.required(1, "txn_id", Types.LongType.get()),
                Types.NestedField.required(2, "event_time", Types.LongType.get()),
                Types.NestedField.required(3, "account_id", Types.LongType.get()),
                Types.NestedField.optional(4, "decision", Types.StringType.get()),
                Types.NestedField.optional(
                        5, "rules", Types.ListType.ofOptional(6, Types.StringType.get())),
                Types.NestedField.required(7, "score", Types.DoubleType.get()),
                Types.NestedField.required(8, "decided_at", Types.LongType.get()));
        ensureTable(loader, id, schema);

        DataStream<RowData> rows = decisionStream
                .map(d -> {
                    GenericRowData row = new GenericRowData(7);
                    row.setField(0, d.txn_id);
                    row.setField(1, d.event_time);
                    row.setField(2, d.account_id);
                    row.setField(3, StringData.fromString(d.decision == null ? "" : d.decision));
                    List<String> rulesList = d.rules;
                    StringData[] ruleArr = new StringData[rulesList == null ? 0 : rulesList.size()];
                    for (int i = 0; i < ruleArr.length; i++) {
                        ruleArr[i] = StringData.fromString(rulesList.get(i));
                    }
                    row.setField(4, new GenericArrayData(ruleArr));
                    row.setField(5, d.score);
                    row.setField(6, d.decided_at);
                    return (RowData) row;
                })
                .name("decisions-to-rowdata");

        TableLoader tableLoader = TableLoader.fromCatalog(loader, id);
        IcebergSink.forRowData(rows)
                .tableLoader(tableLoader)
                .uidPrefix("iceberg-decisions")
                .append();
    }

    public static void attachTransferSink(JobConfig cfg, DataStream<Transfer> transferStream) {
        CatalogLoader loader = createCatalogLoader(cfg);
        TableIdentifier id = TableIdentifier.of(NAMESPACE, "transfer");
        Schema schema = new Schema(
                Types.NestedField.required(1, "transfer_id", Types.LongType.get()),
                Types.NestedField.required(2, "event_time", Types.LongType.get()),
                Types.NestedField.required(3, "from_account", Types.LongType.get()),
                Types.NestedField.required(4, "to_account", Types.LongType.get()),
                Types.NestedField.required(5, "from_bank", Types.LongType.get()),
                Types.NestedField.required(6, "to_bank", Types.LongType.get()),
                Types.NestedField.required(7, "amount_cents", Types.LongType.get()),
                Types.NestedField.optional(8, "currency", Types.StringType.get()),
                Types.NestedField.optional(9, "payment_format", Types.StringType.get()));
        ensureTable(loader, id, schema);

        DataStream<RowData> rows = transferStream
                .map(t -> {
                    GenericRowData row = new GenericRowData(9);
                    row.setField(0, t.transfer_id);
                    row.setField(1, t.event_time);
                    row.setField(2, t.from_account);
                    row.setField(3, t.to_account);
                    row.setField(4, t.from_bank);
                    row.setField(5, t.to_bank);
                    row.setField(6, t.amount_cents);
                    row.setField(7, StringData.fromString(t.currency == null ? "" : t.currency));
                    row.setField(8, StringData.fromString(t.payment_format == null ? "" : t.payment_format));
                    return (RowData) row;
                })
                .name("transfer-to-rowdata");

        TableLoader tableLoader = TableLoader.fromCatalog(loader, id);
        IcebergSink.forRowData(rows)
                .tableLoader(tableLoader)
                .uidPrefix("iceberg-transfer")
                .append();
    }
}
