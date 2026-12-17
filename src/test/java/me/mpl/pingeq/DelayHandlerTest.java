package me.mpl.pingeq;

import io.netty.buffer.*;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

class DelayHandlerTest {
    record Ping(int id) {}
    record Pong(int id) {}
    static final class Fixture implements AutoCloseable {
        final AtomicLong clock = new AtomicLong(TimeUnit.SECONDS.toNanos(1));
        final AtomicInteger target = new AtomicInteger(50);
        final AtomicBoolean enabled = new AtomicBoolean(true);
        final List<String> failures = new ArrayList<>();
        final DelayHandler handler;
        final EmbeddedChannel channel;
        Fixture() { this(8192); }
        Fixture(int limit) {
            handler = new DelayHandler(target::get, enabled::get, limit, new DelayHandler.Probe() {
                public Object packet(int id) { return new Ping(id); }
                public Integer replyId(Object packet) { return packet instanceof Pong p ? p.id : null; }
            }, failures::add, clock::get);
            channel = new EmbeddedChannel(handler);
        }
        void advance(long ms) {
            clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(ms));
            channel.advanceTimeBy(ms, TimeUnit.MILLISECONDS);
            channel.runScheduledPendingTasks();
            channel.runPendingTasks();
        }
        void sample(int ms) {
            advance(250);
            Ping ping = channel.readOutbound();
            assertNotNull(ping);
            advance(ms);
            channel.writeInbound(new Pong(ping.id));
            assertEquals(ms, handler.snapshot().naturalMs(), 0.001);
            assertNull(channel.readInbound(), "owned probe replies must be consumed");
        }
        public void close() { channel.finishAndReleaseAll(); }
    }
    @Test void computesOnlyMissingRttSplitAcrossDirections() {
        assertEquals(20_000_000, Latency.oneWayNanos(50, 10, true));
        assertEquals(0, Latency.oneWayNanos(50, 50, true));
        assertEquals(0, Latency.oneWayNanos(50, 75, true));
        assertEquals(0, Latency.oneWayNanos(50, Double.NaN, true));
        assertEquals(0, Latency.oneWayNanos(50, 10, false));
        assertEquals(0, Latency.oneWayNanos(0, 10, true));
    }
    @Test void delaysActualTrafficInBothDirections() {
        try (Fixture f = new Fixture()) {
            f.sample(10);
            assertEquals(40, f.handler.snapshot().addedMs(), 0.001);
            f.channel.writeInbound("move");
            f.channel.writeOutbound("world");
            assertNull(f.channel.readInbound()); assertNull(f.channel.readOutbound());
            f.advance(19);
            assertNull(f.channel.readInbound()); assertNull(f.channel.readOutbound());
            f.advance(2);
            assertEquals("move", f.channel.readInbound());
            assertEquals("world", f.channel.readOutbound());
        }
    }
    @Test void playersAboveTargetAndUnmeasuredPlayersHaveNoAddedDelay() {
        try (Fixture f = new Fixture()) {
            f.channel.writeInbound("before sample");
            assertEquals("before sample", f.channel.readInbound());
            f.sample(75);
            f.channel.writeInbound("move"); f.channel.writeOutbound("world");
            assertEquals("move", f.channel.readInbound()); assertEquals("world", f.channel.readOutbound());
            assertEquals(0, f.handler.snapshot().addedMs());
        }
    }
    @Test void targetReductionNeverLetsNewPacketsOvertakeQueuedPackets() {
        try (Fixture f = new Fixture()) {
            f.sample(10);
            f.channel.writeInbound("first"); f.channel.writeOutbound("first-out");
            f.target.set(0); f.handler.refresh();
            f.channel.writeInbound("second"); f.channel.writeOutbound("second-out");
            assertNull(f.channel.readInbound()); assertNull(f.channel.readOutbound());
            f.advance(21);
            assertEquals("first", f.channel.readInbound()); assertEquals("second", f.channel.readInbound());
            assertEquals("first-out", f.channel.readOutbound()); assertEquals("second-out", f.channel.readOutbound());
        }
    }
    @Test void disablingDrainsQueuesInOrderAndCanBeEnabledAgain() {
        try (Fixture f = new Fixture()) {
            f.sample(10);
            f.channel.writeInbound("a"); f.channel.writeInbound("b"); f.channel.writeOutbound("c");
            f.enabled.set(false); f.handler.refresh();
            assertEquals("a", f.channel.readInbound()); assertEquals("b", f.channel.readInbound());
            assertEquals("c", f.channel.readOutbound()); assertEquals(0, f.handler.snapshot().addedMs());
            f.enabled.set(true); f.handler.refresh();
            f.channel.writeInbound("d"); assertNull(f.channel.readInbound());
            f.advance(21); assertEquals("d", f.channel.readInbound());
        }
    }
    @Test void closeReleasesBufferedMessagesAndFailsPendingWrite() {
        try (Fixture f = new Fixture()) {
            f.sample(10);
            ByteBuf inbound = Unpooled.buffer().writeByte(1), outbound = Unpooled.buffer().writeByte(2);
            f.channel.writeInbound(inbound);
            var promise = f.channel.newPromise();
            f.channel.pipeline().write(outbound, promise);
            f.channel.close();
            assertEquals(0, inbound.refCnt()); assertEquals(0, outbound.refCnt());
            assertTrue(promise.isDone()); assertFalse(promise.isSuccess());
            assertFalse(f.handler.snapshot().attached());
        }
    }
    @Test void removingHandlerDeliversPendingTrafficAndStopsProbeTask() {
        try (Fixture f = new Fixture()) {
            f.sample(10);
            f.channel.writeInbound("move"); f.channel.writeOutbound("world");
            f.channel.pipeline().remove(f.handler);
            assertEquals("move", f.channel.readInbound()); assertEquals("world", f.channel.readOutbound());
            f.advance(3000); assertNull(f.channel.readOutbound());
        }
    }
    @Test void staleSamplesStopAddingDelay() {
        try (Fixture f = new Fixture()) {
            f.sample(10);
            f.advance(11_000);
            Object msg; while ((msg = f.channel.readOutbound()) != null) assertInstanceOf(Ping.class, msg);
            f.channel.writeInbound("move"); assertEquals("move", f.channel.readInbound());
            assertEquals(0, f.handler.snapshot().addedMs());
        }
    }
    @Test void unrelatedPongsAreForwardedNormally() {
        try (Fixture f = new Fixture()) {
            Pong other = new Pong(123);
            f.channel.writeInbound(other);
            assertSame(other, f.channel.readInbound());
        }
    }
    @Test void queueOverflowClosesInsteadOfBufferingWithoutLimit() {
        try (Fixture f = new Fixture(4)) {
            f.sample(10);
            f.advance(21);
            for (int i = 0; i < 5; i++) f.channel.pipeline().fireChannelRead("packet-" + i);
            assertFalse(f.channel.isActive());
            assertTrue(f.failures.stream().anyMatch(s -> s.contains("queue limit")));
        }
    }
}
