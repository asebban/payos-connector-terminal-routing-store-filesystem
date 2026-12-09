package ma.s2m.payos.connector.state.filesystem;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import ma.s2m.payos.config.connector.ConnectorTerminalDestination;
import ma.s2m.payos.connector.model.ConnectorErrorCategory;
import ma.s2m.payos.connector.state.ConnectorTerminalRoutingRecord;
import ma.s2m.payos.connector.state.IConnectorTerminalRoutingStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Filesystem-backed {@link IConnectorTerminalRoutingStore}: every record lives in one
 * configurable JSON-lines file ({@code connector-terminal-routing.filesystem.path}), loaded
 * into memory once at construction and rewritten atomically (temp file + {@code ATOMIC_MOVE})
 * on every {@link #record}.
 *
 * <p>Deliberately simple — one flat file, no partitioning, no secondary indexes — unlike
 * {@code payos-audit-trail-store-filesystem}, which is built for the full audit-event volume.
 * Terminal-routing evidence (DLQ vs terminal {@code CONNECTOR_STATE}) is bounded to
 * failed/terminal connector executions only, so an in-memory cache plus a full-file rewrite on
 * each write is cheap and keeps the on-disk format trivial to inspect by hand.
 *
 * <p>Suited to a single-node deployment, or one node owning this file exclusively — unlike
 * {@code DatabaseConnectorTerminalRoutingStore}, there is no cross-node write coordination and
 * no durability beyond whatever the underlying filesystem/volume provides.
 */
public final class FilesystemConnectorTerminalRoutingStore implements IConnectorTerminalRoutingStore {

    private static final Logger logger = LoggerFactory.getLogger(FilesystemConnectorTerminalRoutingStore.class);
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final String KEY_SEPARATOR = "\u0000";

    private final Path file;
    private final ReentrantLock lock = new ReentrantLock();
    private final Map<String, ConnectorTerminalRoutingRecord> cache = new LinkedHashMap<>();

    public FilesystemConnectorTerminalRoutingStore(Path file) {
        this.file = file.toAbsolutePath();
        loadFromDisk();
    }

    @Override
    public void record(ConnectorTerminalRoutingRecord routing) {
        if (routing == null) {
            throw new IllegalArgumentException("routing must not be null");
        }
        lock.lock();
        try {
            cache.put(key(routing.correlationId(), routing.connectorType(), routing.connectorName()), routing);
            persist();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to persist connector terminal routing to " + file, e);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public Optional<ConnectorTerminalRoutingRecord> get(String correlationId, String connectorType, String connectorName) {
        lock.lock();
        try {
            return Optional.ofNullable(cache.get(key(correlationId, connectorType, connectorName)));
        } finally {
            lock.unlock();
        }
    }

    @Override
    public List<ConnectorTerminalRoutingRecord> findByDestination(ConnectorTerminalDestination destination) {
        lock.lock();
        try {
            return cache.values().stream()
                    .filter(routing -> routing.destination() == destination)
                    .toList();
        } finally {
            lock.unlock();
        }
    }

    private void loadFromDisk() {
        if (!Files.isRegularFile(file)) {
            logger.info("No existing connector terminal routing file at {}; starting empty", file);
            return;
        }
        try {
            for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
                if (line.isBlank()) {
                    continue;
                }
                Map<String, Object> row = OBJECT_MAPPER.readValue(line, new TypeReference<Map<String, Object>>() {
                });
                ConnectorTerminalRoutingRecord routing = toRecord(row);
                cache.put(key(routing.correlationId(), routing.connectorType(), routing.connectorName()), routing);
            }
            logger.info("Loaded {} connector terminal routing record(s) from {}", cache.size(), file);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read connector terminal routing file " + file, e);
        }
    }

    /** Rewrites the whole file from {@link #cache}; called with {@link #lock} held. */
    private void persist() throws IOException {
        Path parent = file.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        Path temp = parent != null
                ? parent.resolve(file.getFileName() + ".tmp")
                : Path.of(file.getFileName() + ".tmp");

        StringBuilder content = new StringBuilder();
        for (ConnectorTerminalRoutingRecord routing : cache.values()) {
            content.append(OBJECT_MAPPER.writeValueAsString(toParams(routing))).append(System.lineSeparator());
        }
        Files.writeString(temp, content.toString(), StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);

        try {
            Files.move(temp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            // Some filesystems/volumes (e.g. certain network shares) don't support an atomic
            // move; fall back to a plain replace rather than fail the write outright.
            Files.move(temp, file, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private static String key(String correlationId, String connectorType, String connectorName) {
        return correlationId + KEY_SEPARATOR + connectorType + KEY_SEPARATOR + connectorName;
    }

    private static Map<String, Object> toParams(ConnectorTerminalRoutingRecord routing) {
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("correlationId", routing.correlationId());
        params.put("connectorType", routing.connectorType());
        params.put("connectorName", routing.connectorName());
        params.put("tenantId", routing.tenantId());
        params.put("idempotencyKey", routing.idempotencyKey());
        params.put("attemptCount", routing.attemptCount());
        params.put("errorCategory", routing.errorCategory().name());
        params.put("destination", routing.destination().name());
        params.put("reason", routing.reason());
        params.put("recordedAt", routing.recordedAt().toEpochMilli());
        return params;
    }

    private static ConnectorTerminalRoutingRecord toRecord(Map<String, Object> row) {
        return new ConnectorTerminalRoutingRecord(
                toString(row.get("connectorType")),
                toString(row.get("connectorName")),
                toString(row.get("tenantId")),
                toString(row.get("correlationId")),
                toString(row.get("idempotencyKey")),
                toInt(row.get("attemptCount")),
                ConnectorErrorCategory.valueOf(toString(row.get("errorCategory"))),
                ConnectorTerminalDestination.valueOf(toString(row.get("destination"))),
                toString(row.get("reason")),
                Instant.ofEpochMilli(toLong(row.get("recordedAt"))));
    }

    private static int toInt(Object value) {
        if (value instanceof Number n) {
            return n.intValue();
        }
        if (value instanceof String s) {
            try {
                return Integer.parseInt(s);
            } catch (NumberFormatException ignored) {
            }
        }
        return 1;
    }

    private static long toLong(Object value) {
        if (value instanceof Number n) {
            return n.longValue();
        }
        if (value instanceof String s) {
            try {
                return Long.parseLong(s);
            } catch (NumberFormatException ignored) {
            }
        }
        return System.currentTimeMillis();
    }

    private static String toString(Object value) {
        return value != null ? value.toString() : null;
    }
}
