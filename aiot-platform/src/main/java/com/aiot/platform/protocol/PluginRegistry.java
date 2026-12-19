// aiot-platform/src/main/java/com/aiot/platform/protocol/PluginRegistry.java
package com.aiot.platform.protocol;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public final class PluginRegistry {

    private final Map<String, ProtocolPlugin> plugins = new HashMap<>();

    public PluginRegistry(List<ProtocolPlugin> discovered) {
        for (ProtocolPlugin plugin : discovered) {
            ProtocolPlugin previous = plugins.put(plugin.id(), plugin);
            if (previous != null) {
                throw new IllegalArgumentException("duplicate protocol plugin id: " + plugin.id());
            }
        }
    }

    public Optional<ProtocolPlugin> find(String pluginId) {
        return Optional.ofNullable(plugins.get(pluginId));
    }
}