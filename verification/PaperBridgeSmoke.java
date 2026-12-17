package me.mpl.pingeq;

import io.netty.channel.embedded.EmbeddedChannel;
import java.lang.reflect.Field;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/** Runs with the patched Paper jar and its own runtime libraries, without starting a server. */
public final class PaperBridgeSmoke {
    public static void main(String[] args) throws Exception {
        PaperConnection bridge = new PaperConnection();
        Object ping = bridge.ping(-42);
        if (!ping.getClass().getName().endsWith("ClientboundPingPacket")) throw new AssertionError("Wrong ping type");
        Object pong = Class.forName("net.minecraft.network.protocol.common.ServerboundPongPacket").getConstructor(int.class).newInstance(-42);
        if (bridge.pongId(pong) != -42) throw new AssertionError("Wrong pong id");
        checkField("net.minecraft.server.level.ServerPlayer", "net.minecraft.server.network.ServerGamePacketListenerImpl");
        checkField("net.minecraft.server.network.ServerGamePacketListenerImpl", "net.minecraft.network.Connection");
        checkField("net.minecraft.network.Connection", "io.netty.channel.Channel");
        Class.forName("org.bukkit.craftbukkit.entity.CraftPlayer", false, PaperBridgeSmoke.class.getClassLoader()).getMethod("getHandle");
        AtomicLong clock = new AtomicLong(1_000_000_000L);
        AtomicBoolean enabled = new AtomicBoolean(true);
        DelayHandler handler = new DelayHandler(() -> 50, enabled::get, 8192, new DelayHandler.Probe() {
            public Object packet(int id) throws Exception { return bridge.ping(id); }
            public Integer replyId(Object msg) throws Exception { return bridge.pongId(msg); }
        }, reason -> { throw new AssertionError(reason); }, clock::get);
        EmbeddedChannel channel = new EmbeddedChannel(handler);
        clock.addAndGet(250_000_000L); channel.advanceTimeBy(250, TimeUnit.MILLISECONDS); channel.runScheduledPendingTasks();
        Object measuredPing = channel.readOutbound();
        int id = (Integer) measuredPing.getClass().getMethod("getId").invoke(measuredPing);
        clock.addAndGet(10_000_000L); channel.advanceTimeBy(10, TimeUnit.MILLISECONDS);
        channel.writeInbound(pong.getClass().getConstructor(int.class).newInstance(id));
        if (Math.abs(handler.snapshot().addedMs() - 40) > 0.01) throw new AssertionError("Expected 40ms added RTT");
        channel.writeInbound("move"); channel.writeOutbound("world");
        if (channel.readInbound() != null || channel.readOutbound() != null) throw new AssertionError("Traffic was not delayed");
        clock.addAndGet(21_000_000L); channel.advanceTimeBy(21, TimeUnit.MILLISECONDS); channel.runScheduledPendingTasks();
        if (!"move".equals(channel.readInbound()) || !"world".equals(channel.readOutbound())) throw new AssertionError("Traffic was not delivered");
        channel.finishAndReleaseAll();
        System.out.println("PASS: Paper 1.21.11 packet constructors, reply accessor, connection fields and CraftPlayer bridge.");
        System.out.println("PASS: Paper runtime Netty " + io.netty.util.Version.identify().get("netty-transport") + "; 10ms natural + 40ms added, bidirectional gameplay delay.");
    }
    private static void checkField(String owner, String type) throws Exception {
        for (Class<?> c = Class.forName(owner, false, PaperBridgeSmoke.class.getClassLoader()); c != null; c = c.getSuperclass()) {
            for (Field f : c.getDeclaredFields()) if (f.getType().getName().equals(type)) return;
        }
        throw new AssertionError("Missing connection field: " + owner + " -> " + type);
    }
}
