package ma.s2m.payos.connector.state.filesystem;

import ma.s2m.payos.config.IConfigSpec;
import ma.s2m.payos.connector.state.ConnectorTerminalRoutingStoreException;
import ma.s2m.payos.connector.state.IConnectorTerminalRoutingStore;
import ma.s2m.payos.connector.state.IConnectorTerminalRoutingStoreFactory;

import java.nio.file.Path;
import java.util.Map;

/**
 * Builds a {@link FilesystemConnectorTerminalRoutingStore} for {@code storeType="filesystem"}.
 *
 * <p>Registered under
 * {@code META-INF/services/ma.s2m.payos.connector.state.IConnectorTerminalRoutingStoreFactory}
 * for discovery via {@code ServiceLoader} from {@code ConnectorTerminalRoutingStores.resolve},
 * exactly like {@code DatabaseConnectorTerminalRoutingStoreFactory}.
 */
public final class FilesystemConnectorTerminalRoutingStoreFactory implements IConnectorTerminalRoutingStoreFactory {

    private static final String TYPE = "filesystem";

    @Override
    public boolean supports(String type) {
        return TYPE.equalsIgnoreCase(type);
    }

    @Override
    @SuppressWarnings("unchecked")
    public IConnectorTerminalRoutingStore create(Map<String, Object> config) {
        Object filesystemParams = config == null
                ? null
                : config.get(IConfigSpec.ConnectorTerminalRouting.Filesystem.name);
        Map<String, Object> filesystemConfig = filesystemParams instanceof Map<?, ?> map
                ? (Map<String, Object>) map
                : Map.of();

        Object pathValue = filesystemConfig.get(IConfigSpec.ConnectorTerminalRouting.Filesystem.PATH);
        if (pathValue == null || String.valueOf(pathValue).isBlank()) {
            throw new ConnectorTerminalRoutingStoreException(
                    "connector-terminal-routing.storeType='filesystem' requires "
                            + "'connector-terminal-routing.filesystem.path' to be configured "
                            + "(path to the JSON-lines file where routing records are stored).");
        }

        return new FilesystemConnectorTerminalRoutingStore(Path.of(String.valueOf(pathValue)));
    }
}
