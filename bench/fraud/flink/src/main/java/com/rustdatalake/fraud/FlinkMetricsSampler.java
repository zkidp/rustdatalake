package com.rustdatalake.fraud;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Lightweight background Flink REST API metrics sampler (T36 Step 4).
 *
 * <p>Polls the JobManager REST API every {@code intervalMs} (default 5000 ms) and writes
 * timestamped samples (checkpoint durations, operator backpressure ratios, per-operator record
 * throughput, and watermark lag) as JSONL plus a rolling summary JSON into the configured
 * metrics directory (mounted to the benchmark results directory when
 * {@code RDL_FRAUD_FLINK_METRICS_DIR} is set).
 */
public final class FlinkMetricsSampler {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private FlinkMetricsSampler() {}

    public static void main(String[] args) throws Exception {
        if (args.length > 0 && "--wait-running".equals(args[0])) {
            String baseUrl = args.length > 1 ? args[1].replaceAll("/+$", "") : "http://127.0.0.1:8081";
            long timeoutSecs = args.length > 2 ? Long.parseLong(args[2]) : 120L;
            waitUntilRunning(baseUrl, timeoutSecs);
            return;
        }
        String baseUrl = args.length > 0 ? args[0].replaceAll("/+$", "") : "http://127.0.0.1:8081";
        Path outDir = Path.of(args.length > 1 ? args[1] : "/metrics");
        String prefix = args.length > 2 ? args[2] : "flink";
        long intervalMs = args.length > 3 ? Long.parseLong(args[3]) : 5000L;

        if (!Files.isDirectory(outDir)) {
            try {
                Files.createDirectories(outDir);
            } catch (IOException e) {
                outDir = Path.of("/tmp/flink-metrics");
                Files.createDirectories(outDir);
            }
        }

        String runStamp = Long.toString(Instant.now().toEpochMilli());
        Path jsonlPath = outDir.resolve("flink_metrics_" + prefix + "_" + runStamp + ".jsonl");
        Path summaryPath = outDir.resolve("flink_metrics_" + prefix + "_" + runStamp + "_summary.json");
        Path latestPath = outDir.resolve("flink_metrics_latest.json");

        HttpClient http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(3))
                .build();

        Map<String, VertexAgg> vertexAggs = new LinkedHashMap<>();
        int sampleCount = 0;

        while (!Thread.currentThread().isInterrupted()) {
            try {
                JsonNode overview = getJson(http, baseUrl + "/jobs/overview");
                JsonNode jobs = overview != null ? overview.path("jobs") : null;
                if (jobs != null && jobs.isArray() && !jobs.isEmpty()) {
                    JsonNode job = selectRunningOrLatest(jobs);
                    String jid = job.path("jid").asText("");
                    String state = job.path("state").asText("");
                    if (!jid.isEmpty()) {
                        long nowMs = System.currentTimeMillis();
                        ObjectNode sample = MAPPER.createObjectNode();
                        sample.put("ts_ms", nowMs);
                        sample.put("job_id", jid);
                        sample.put("job_name", job.path("name").asText(""));
                        sample.put("state", state);

                        // 1. Checkpoints
                        JsonNode cp = getJson(http, baseUrl + "/jobs/" + jid + "/checkpoints");
                        if (cp != null) {
                            ObjectNode cpOut = MAPPER.createObjectNode();
                            cpOut.set("counts", cp.path("counts"));
                            JsonNode summary = cp.path("summary");
                            cpOut.set("end_to_end_duration", summary.path("end_to_end_duration"));
                            cpOut.set("state_size", summary.path("state_size"));
                            cpOut.set("alignment_buffered", summary.path("alignment_buffered"));
                            JsonNode latest = cp.path("latest").path("completed");
                            if (!latest.isMissingNode() && !latest.isNull()) {
                                ObjectNode lat = MAPPER.createObjectNode();
                                lat.put("id", latest.path("id").asLong(-1));
                                lat.put("end_to_end_duration", latest.path("end_to_end_duration").asLong(-1));
                                lat.put("state_size", latest.path("state_size").asLong(-1));
                                cpOut.set("latest_completed", lat);
                            }
                            sample.set("checkpoints", cpOut);
                        }

                        // 2. Vertices: backpressure, throughput, watermarks
                        JsonNode details = getJson(http, baseUrl + "/jobs/" + jid);
                        ArrayNode vertsOut = MAPPER.createArrayNode();
                        if (details != null && details.path("vertices").isArray()) {
                            for (JsonNode v : details.path("vertices")) {
                                String vid = v.path("id").asText("");
                                String vname = v.path("name").asText("");
                                int parallelism = v.path("parallelism").asInt(1);

                                ObjectNode vNode = MAPPER.createObjectNode();
                                vNode.put("id", vid);
                                vNode.put("name", vname);
                                vNode.put("parallelism", parallelism);

                                // Backpressure
                                JsonNode bp = getJson(
                                        http, baseUrl + "/jobs/" + jid + "/vertices/" + vid + "/backpressure");
                                double maxBpRatio = 0.0;
                                double maxBusyRatio = 0.0;
                                String bpLevel = "unknown";
                                if (bp != null) {
                                    bpLevel = bp.path("backpressure-level").asText("unknown");
                                    for (JsonNode st : bp.path("subtasks")) {
                                        maxBpRatio = Math.max(maxBpRatio, st.path("ratio").asDouble(0.0));
                                        maxBusyRatio = Math.max(maxBusyRatio, st.path("busyRatio").asDouble(0.0));
                                    }
                                }
                                vNode.put("backpressure_level", bpLevel);
                                vNode.put("max_backpressure_ratio", maxBpRatio);
                                vNode.put("max_busy_ratio", maxBusyRatio);

                                // Cumulative records from job vertex details (always populated in Flink REST API)
                                JsonNode vm = v.path("metrics");
                                long readRecords = vm.path("read-records").asLong(0L);
                                long writeRecords = vm.path("write-records").asLong(0L);
                                VertexAgg agg = vertexAggs.computeIfAbsent(vname, k -> new VertexAgg(vname, parallelism));
                                double inRateSum = agg.deltaRateIn(readRecords, nowMs);
                                double outRateSum = agg.deltaRateOut(writeRecords, nowMs);

                                // Discover watermark & rate metric IDs on this vertex (Flink prefixes subtask/operator names)
                                long minInputWm = Long.MIN_VALUE;
                                long minOutputWm = Long.MIN_VALUE;
                                JsonNode allMetricIds = getJson(
                                        http, baseUrl + "/jobs/" + jid + "/vertices/" + vid + "/metrics");
                                if (allMetricIds != null && allMetricIds.isArray()) {
                                    StringBuilder wmQuery = new StringBuilder();
                                    for (JsonNode midNode : allMetricIds) {
                                        String mid = midNode.path("id").asText("");
                                        if (mid.endsWith(".currentInputWatermark")
                                                || mid.endsWith(".currentOutputWatermark")) {
                                            if (wmQuery.length() > 0) {
                                                wmQuery.append(',');
                                            }
                                            wmQuery.append(java.net.URLEncoder.encode(mid, StandardCharsets.UTF_8));
                                        }
                                    }
                                    if (wmQuery.length() > 0) {
                                        JsonNode wmVals = getJson(
                                                http,
                                                baseUrl + "/jobs/" + jid + "/vertices/" + vid
                                                        + "/metrics?get=" + wmQuery);
                                        if (wmVals != null && wmVals.isArray()) {
                                            for (JsonNode m : wmVals) {
                                                String mid = m.path("id").asText("");
                                                long val = parseLongSafe(m.path("value").asText(""));
                                                if (val > 0 && val < Long.MAX_VALUE / 2) {
                                                    if (mid.endsWith(".currentInputWatermark")) {
                                                        minInputWm = (minInputWm == Long.MIN_VALUE)
                                                                ? val : Math.min(minInputWm, val);
                                                    } else if (mid.endsWith(".currentOutputWatermark")) {
                                                        minOutputWm = (minOutputWm == Long.MIN_VALUE)
                                                                ? val : Math.min(minOutputWm, val);
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }

                                vNode.put("read_records", readRecords);
                                vNode.put("write_records", writeRecords);
                                vNode.put("records_in_per_sec", inRateSum);
                                vNode.put("records_out_per_sec", outRateSum);
                                long inputWmLagMs = (minInputWm > 0 && minInputWm < Long.MAX_VALUE / 2)
                                        ? Math.max(0L, nowMs - minInputWm)
                                        : -1L;
                                long outputWmLagMs = (minOutputWm > 0 && minOutputWm < Long.MAX_VALUE / 2)
                                        ? Math.max(0L, nowMs - minOutputWm)
                                        : -1L;
                                vNode.put("input_watermark_ms", minInputWm);
                                vNode.put("output_watermark_ms", minOutputWm);
                                vNode.put("input_watermark_lag_ms", inputWmLagMs);
                                vNode.put("output_watermark_lag_ms", outputWmLagMs);

                                vertsOut.add(vNode);
                                agg.record(maxBpRatio, maxBusyRatio, inRateSum, outRateSum, inputWmLagMs, outputWmLagMs);
                            }
                        }
                        sample.set("vertices", vertsOut);

                        sampleCount++;
                        appendLine(jsonlPath, MAPPER.writeValueAsString(sample));

                        ObjectNode roll = MAPPER.createObjectNode();
                        roll.put("prefix", prefix);
                        roll.put("job_id", jid);
                        roll.put("job_name", job.path("name").asText(""));
                        roll.put("state", state);
                        roll.put("samples", sampleCount);
                        roll.put("last_sample_ms", nowMs);
                        if (sample.has("checkpoints")) {
                            roll.set("checkpoints", sample.get("checkpoints"));
                        }
                        ArrayNode aggArr = MAPPER.createArrayNode();
                        for (VertexAgg va : vertexAggs.values()) {
                            aggArr.add(va.toJson());
                        }
                        roll.set("vertices_summary", aggArr);
                        String summaryJson = MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(roll);
                        writeText(summaryPath, summaryJson);
                        writeText(latestPath, summaryJson);
                    }
                }
            } catch (Exception ignored) {
                // JobManager may still be starting or shutting down
            }
            Thread.sleep(intervalMs);
        }
    }

    private static void waitUntilRunning(String baseUrl, long timeoutSecs) throws Exception {
        HttpClient http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(3))
                .build();
        long deadline = System.currentTimeMillis() + timeoutSecs * 1000L;
        while (System.currentTimeMillis() < deadline) {
            JsonNode overview = getJson(http, baseUrl + "/jobs/overview");
            JsonNode jobs = overview != null ? overview.path("jobs") : null;
            if (jobs != null && jobs.isArray() && !jobs.isEmpty()) {
                for (JsonNode j : jobs) {
                    String state = j.path("state").asText("");
                    if ("RUNNING".equalsIgnoreCase(state)) {
                        System.out.println("Flink job RUNNING: " + j.path("jid").asText("") + " (" + j.path("name").asText("") + ")");
                        return;
                    }
                    if ("FAILED".equalsIgnoreCase(state) || "CANCELED".equalsIgnoreCase(state)) {
                        throw new IllegalStateException("Flink job entered terminal state " + state + ": " + j);
                    }
                }
            }
            Thread.sleep(500L);
        }
        throw new IllegalStateException("Timed out after " + timeoutSecs + "s waiting for Flink job to reach RUNNING");
    }

    private static JsonNode selectRunningOrLatest(JsonNode jobs) {
        for (JsonNode j : jobs) {
            if ("RUNNING".equalsIgnoreCase(j.path("state").asText(""))) {
                return j;
            }
        }
        return jobs.get(0);
    }

    private static JsonNode getJson(HttpClient http, String url) {
        try {
            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(url))
                    .timeout(Duration.ofSeconds(3))
                    .GET()
                    .build();
            HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
                return MAPPER.readTree(resp.body());
            }
        } catch (Exception ignored) {
            // transient error
        }
        return null;
    }

    private static void appendLine(Path path, String line) throws IOException {
        boolean existed = Files.exists(path);
        Files.writeString(
                path,
                line + "\n",
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND);
        if (!existed) {
            makeWorldReadableWritable(path);
        }
    }

    private static void writeText(Path path, String content) throws IOException {
        boolean existed = Files.exists(path);
        Files.writeString(
                path,
                content + "\n",
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING);
        if (!existed) {
            makeWorldReadableWritable(path);
        }
    }

    private static void makeWorldReadableWritable(Path path) {
        try {
            Files.setPosixFilePermissions(path, PosixFilePermissions.fromString("rw-rw-rw-"));
        } catch (Exception ignored) {
            // non-POSIX filesystem
        }
    }

    private static long parseLongSafe(String s) {
        try {
            return Long.parseLong(s.trim());
        } catch (Exception e) {
            return Long.MIN_VALUE;
        }
    }

    private static final class VertexAgg {
        final String name;
        final int parallelism;
        int n = 0;
        long prevTsMs = -1;
        long prevRead = 0;
        long prevWrite = 0;
        long lastRead = 0;
        long lastWrite = 0;
        double sumBp = 0.0;
        double maxBp = 0.0;
        double maxBusy = 0.0;
        double sumInRate = 0.0;
        double maxInRate = 0.0;
        double sumOutRate = 0.0;
        double maxOutRate = 0.0;
        long wmSamples = 0;
        long sumInWmLag = 0;
        long maxInWmLag = -1;
        long outWmSamples = 0;
        long sumOutWmLag = 0;
        long maxOutWmLag = -1;

        VertexAgg(String name, int parallelism) {
            this.name = name;
            this.parallelism = parallelism;
        }

        double deltaRateIn(long readRecords, long nowMs) {
            lastRead = readRecords;
            if (prevTsMs < 0 || nowMs <= prevTsMs) {
                return 0.0;
            }
            return Math.max(0L, readRecords - prevRead) * 1000.0 / (nowMs - prevTsMs);
        }

        double deltaRateOut(long writeRecords, long nowMs) {
            lastWrite = writeRecords;
            double rate = (prevTsMs < 0 || nowMs <= prevTsMs)
                    ? 0.0
                    : Math.max(0L, writeRecords - prevWrite) * 1000.0 / (nowMs - prevTsMs);
            prevTsMs = nowMs;
            prevRead = lastRead;
            prevWrite = writeRecords;
            return rate;
        }

        void record(double bp, double busy, double inRate, double outRate, long inWmLag, long outWmLag) {
            n++;
            sumBp += bp;
            maxBp = Math.max(maxBp, bp);
            maxBusy = Math.max(maxBusy, busy);
            sumInRate += inRate;
            maxInRate = Math.max(maxInRate, inRate);
            sumOutRate += outRate;
            maxOutRate = Math.max(maxOutRate, outRate);
            if (inWmLag >= 0) {
                wmSamples++;
                sumInWmLag += inWmLag;
                maxInWmLag = Math.max(maxInWmLag, inWmLag);
            }
            if (outWmLag >= 0) {
                outWmSamples++;
                sumOutWmLag += outWmLag;
                maxOutWmLag = Math.max(maxOutWmLag, outWmLag);
            }
        }

        ObjectNode toJson() {
            ObjectNode o = MAPPER.createObjectNode();
            o.put("name", name);
            o.put("parallelism", parallelism);
            o.put("samples", n);
            o.put("total_read_records", lastRead);
            o.put("total_write_records", lastWrite);
            o.put("avg_backpressure_ratio", n > 0 ? sumBp / n : 0.0);
            o.put("max_backpressure_ratio", maxBp);
            o.put("max_busy_ratio", maxBusy);
            o.put("avg_records_in_per_sec", n > 0 ? sumInRate / n : 0.0);
            o.put("max_records_in_per_sec", maxInRate);
            o.put("avg_records_out_per_sec", n > 0 ? sumOutRate / n : 0.0);
            o.put("max_records_out_per_sec", maxOutRate);
            o.put("avg_input_watermark_lag_ms", wmSamples > 0 ? (double) sumInWmLag / wmSamples : -1.0);
            o.put("max_input_watermark_lag_ms", maxInWmLag);
            o.put("avg_output_watermark_lag_ms", outWmSamples > 0 ? (double) sumOutWmLag / outWmSamples : -1.0);
            o.put("max_output_watermark_lag_ms", maxOutWmLag);
            return o;
        }
    }
}
