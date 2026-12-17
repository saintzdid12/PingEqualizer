package me.mpl.pingeq;

import io.netty.channel.Channel;
import org.bukkit.entity.Player;
import java.lang.reflect.*;

/** Small, version-gated bridge to Paper's Mojang-mapped network objects. */
final class PaperConnection {
    private final Constructor<?> ping;
    private final Class<?> pong;
    private final Method pongId;

    PaperConnection() throws ReflectiveOperationException {
        ping = Class.forName("net.minecraft.network.protocol.common.ClientboundPingPacket").getConstructor(int.class);
        pong = Class.forName("net.minecraft.network.protocol.common.ServerboundPongPacket");
        pongId = pong.getMethod("getId");
    }
    Object ping(int id) throws ReflectiveOperationException { return ping.newInstance(id); }
    Integer pongId(Object packet) throws ReflectiveOperationException {
        return pong.isInstance(packet) ? (Integer) pongId.invoke(packet) : null;
    }
    Channel channel(Player player) throws ReflectiveOperationException {
        Object handle = player.getClass().getMethod("getHandle").invoke(player);
        Object listener = field(handle, "net.minecraft.server.network.ServerGamePacketListenerImpl");
        Object connection = field(listener, "net.minecraft.network.Connection");
        return (Channel) field(connection, "io.netty.channel.Channel");
    }
    private static Object field(Object owner, String typeName) throws ReflectiveOperationException {
        for (Class<?> c = owner.getClass(); c != null; c = c.getSuperclass()) {
            for (Field f : c.getDeclaredFields()) {
                if (!Modifier.isStatic(f.getModifiers()) && f.getType().getName().equals(typeName)) {
                    f.setAccessible(true);
                    return f.get(owner);
                }
            }
        }
        throw new NoSuchFieldException(owner.getClass().getName() + " -> " + typeName);
    }
}
