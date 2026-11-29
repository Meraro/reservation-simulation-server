package com.example.reservation;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariDataSource;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.web.context.request.NativeWebRequest;
import org.springframework.web.context.request.async.DeferredResult;
import org.springframework.web.context.request.async.DeferredResultProcessingInterceptor;
import org.springframework.web.context.request.async.WebAsyncUtils;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;

@Component
@Profile("experiment")
class ExperimentTelemetry extends OncePerRequestFilter {
    private static final Pattern ID = Pattern.compile("[a-zA-Z0-9-]{1,80}");
    private final ObjectMapper json;
    private final HikariDataSource pool;
    private final BufferedWriter file;
    private final String strategy;
    private final String cancellationStrategy;
    private final boolean batchEnabled;
    private final String processingMode;
    private final int batchWorkers;
    private final boolean fixedQueues;
    private final int batchSize;
    private final int batchPending;
    private final boolean readTimingEnabled;
    private final String revision;
    private final Map<String, long[]> counts = new HashMap<>();
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
    private boolean closed;

    ExperimentTelemetry(ObjectMapper json, HikariDataSource pool,
            @Value("${experiment.directory:runs/server}") Path directory,
            @Value("${reservation.strategy}") String strategy,
            @Value("${reservation.cancellation-strategy}") String cancellationStrategy,
            @Value("${reservation.batch.enabled}") boolean batchEnabled,
            @Value("${reservation.batch.scope:PRODUCT}") ProductReservationBatcher.Scope batchScope,
            @Value("${reservation.batch.workers:4}") int batchWorkers,
            @Value("${reservation.batch.max-size}") int batchSize,
            @Value("${reservation.batch.max-pending:1024}") int batchPending,
            @Value("${experiment.read-timing:false}") boolean readTimingEnabled,
            @Value("${experiment.revision:unknown}") String revision) throws IOException {
        this.json = json;
        this.pool = pool;
        this.strategy = strategy;
        this.cancellationStrategy = cancellationStrategy;
        this.batchEnabled = batchEnabled;
        this.processingMode = batchEnabled ? batchScope.name() + "_QUEUE" : cancellationStrategy;
        this.batchWorkers = batchScope == ProductReservationBatcher.Scope.GLOBAL ? 1 : batchWorkers;
        this.fixedQueues = batchScope == ProductReservationBatcher.Scope.FIXED;
        this.batchSize = batchSize;
        this.batchPending = batchPending;
        this.readTimingEnabled = readTimingEnabled;
        this.revision = revision;
        Files.createDirectories(directory);
        file = Files.newBufferedWriter(directory.resolve("server-" + UUID.randomUUID() + ".jsonl"));
        logger.info("Experiment strategy=" + strategy + ", pool=" + pool.getMaximumPoolSize()
                + ", revision=" + revision + ", directory=" + directory.toAbsolutePath());
        timer.scheduleWithFixedDelay(this::sample, 0, 1, TimeUnit.SECONDS);
    }

    private synchronized void count(String run, int index) {
        counts.computeIfAbsent(run, key -> new long[2])[index]++;
    }

    private synchronized void sample() {
        if (closed) return;
        try {
            write(Map.of("type", "sample", "ts", System.currentTimeMillis(),
                    "strategy", strategy, "counts", counts));
            counts.clear();
            file.flush();
        } catch (IOException e) {
            logger.error("Experiment sample failed", e);
        }
    }

    private synchronized void write(Object row) throws IOException {
        file.write(json.writeValueAsString(row));
        file.newLine();
    }

    synchronized void recordBatch(long productId, int size, double transactionMs,
            List<Double> queueWaitMs, boolean stockUpdated) {
        if (closed) return;
        try {
            write(Map.of("type", "batch", "ts", System.currentTimeMillis(), "productId", productId,
                    "size", size, "transactionMs", transactionMs, "queueWaitMs", queueWaitMs,
                    "stockUpdates", stockUpdated ? 1 : 0, "commits", 1));
        } catch (IOException e) {
            logger.error("Experiment batch log failed", e);
        }
    }

    boolean timesProductRead(HttpServletRequest request) {
        if (!readTimingEnabled) return false;
        String run = request.getHeader("X-Run-Id");
        String id = request.getHeader("X-Request-Id");
        return run != null && id != null && ID.matcher(run).matches() && ID.matcher(id).matches();
    }

    synchronized void recordProductRead(HttpServletRequest request, long productId, double acquireMs, double sqlMs) {
        if (closed) return;
        try {
            write(Map.of("type", "product-read", "ts", System.currentTimeMillis(),
                    "run", request.getHeader("X-Run-Id"), "id", request.getHeader("X-Request-Id"),
                    "productId", productId, "acquireMs", acquireMs, "sqlMs", sqlMs));
        } catch (IOException e) {
            logger.error("Experiment product read log failed", e);
        }
    }

    @Override
    protected void doFilterInternal(HttpServletRequest req, HttpServletResponse res, FilterChain chain)
            throws IOException, ServletException {
        String run = req.getHeader("X-Run-Id");
        String id = req.getHeader("X-Request-Id");
        if (run == null || id == null || !ID.matcher(run).matches() || !ID.matcher(id).matches()) {
            chain.doFilter(req, res);
            return;
        }
        long start = System.nanoTime();
        long startEpochMs = System.currentTimeMillis();
        count(run, 0);
        var deferred = new AtomicBoolean();
        res.setHeader("X-Server-Epoch-Ms", Long.toString(Instant.now().toEpochMilli()));
        res.setHeader("X-Reservation-Strategy", strategy);
        if ("probe".equals(id)) {
            res.setHeader("X-Experiment-Revision", revision);
            res.setHeader("X-Cancellation-Strategy", cancellationStrategy);
            res.setHeader("X-Reservation-Mode", batchEnabled ? "BATCH" : "DIRECT");
            res.setHeader("X-Processing-Mode", processingMode);
            res.setHeader("X-Request-Metrics", "server-v1");
            if (batchEnabled) {
                res.setIntHeader("X-Batch-Workers", batchWorkers);
                if (fixedQueues) res.setIntHeader("X-Batch-Partitions", batchWorkers);
                res.setIntHeader("X-Batch-Max-Size", batchSize);
                res.setIntHeader("X-Batch-Max-Pending", batchPending);
            }
            res.setHeader("X-Server-Java", System.getProperty("java.version"));
            res.setHeader("X-Server-OS", System.getProperty("os.name"));
            res.setIntHeader("X-Pool-Size", pool.getMaximumPoolSize());
        }
        if (batchEnabled) {
            WebAsyncUtils.getAsyncManager(req).registerDeferredResultInterceptor(this, new DeferredResultProcessingInterceptor() {
                @Override
                public <T> void beforeConcurrentHandling(NativeWebRequest request, DeferredResult<T> result) {
                    deferred.set(true);
                }

                @Override
                public <T> void afterCompletion(NativeWebRequest request, DeferredResult<T> result) {
                    recordRequest(req, run, id, start, startEpochMs, res.getStatus());
                }
            });
        }
        boolean finished = false;
        try {
            chain.doFilter(req, res);
            finished = true;
        } finally {
            if (!deferred.get()) {
                recordRequest(req, run, id, start, startEpochMs, finished ? res.getStatus() : 500);
            }
        }
    }

    private void recordRequest(HttpServletRequest req, String run, String id, long start, long startEpochMs, int status) {
        count(run, 1);
        double ms = (System.nanoTime() - start) / 1e6;
        try {
            write(Map.of("type", "request", "run", run, "id", id, "ts", System.currentTimeMillis(),
                    "startTs", startEpochMs, "method", req.getMethod(), "path", req.getRequestURI(), "status", status, "ms", ms));
        } catch (IOException e) {
            logger.error("Experiment request log failed", e);
        }
    }

    @Override
    public synchronized void destroy() {
        if (closed) return;
        timer.shutdownNow();
        sample();
        closed = true;
        try {
            file.close();
        } catch (IOException e) {
            logger.error("Experiment log close failed", e);
        }
    }
}
