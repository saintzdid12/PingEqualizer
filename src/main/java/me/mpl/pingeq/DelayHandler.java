package me.mpl.pingeq;

import io.netty.channel.*;
import io.netty.util.ReferenceCountUtil;
import java.nio.channels.ClosedChannelException;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.*;

/** All mutable queue and measurement state belongs to this channel's event loop. */
final class DelayHandler extends ChannelDuplexHandler {
    interface Probe {
        Object packet(int id) throws Exception;
        Integer replyId(Object packet) throws Exception;
    }
    record Snapshot(double naturalMs, double addedMs, long sampleAgeMs, boolean attached, boolean suspended) {}
    private record Event(long due, Object packet, ChannelPromise promise, boolean marker) {}
    private final ArrayDeque<Event> inbound = new ArrayDeque<>(), outbound = new ArrayDeque<>();
    private final Map<Integer, Long> probes = new HashMap<>();
    private final LongSupplier clock;
    private final IntSupplier target;
    private final BooleanSupplier enabled;
    private final Probe probe;
    private final int limit;
    private final Consumer<String> failure;
    private ChannelHandlerContext ctx;
    private ScheduledFuture<?> wakeup, probeTask;
    private long naturalAt, lastIn, lastOut;
    private double naturalMs = Double.NaN;
    private volatile Snapshot snapshot = new Snapshot(Double.NaN, 0, Long.MAX_VALUE, false, false);
    private boolean stopped, suspended;

    DelayHandler(IntSupplier target, BooleanSupplier enabled, int limit, Probe probe, Consumer<String> failure) {
        this(target, enabled, limit, probe, failure, System::nanoTime);
    }
    DelayHandler(IntSupplier target, BooleanSupplier enabled, int limit, Probe probe, Consumer<String> failure, LongSupplier clock) {
        this.clock = clock;
        this.target = target; this.enabled = enabled; this.limit = limit; this.probe = probe; this.failure = failure;
    }
    Snapshot snapshot() { return snapshot; }
    @Override public void handlerAdded(ChannelHandlerContext ctx) {
        this.ctx = ctx;
        publish();
        probeTask = ctx.executor().scheduleAtFixedRate(this::probe, 250, 2000, TimeUnit.MILLISECONDS);
    }
    private void probe() {
        if (stopped || suspended || !ctx.channel().isActive()) return;
        long now = clock.getAsLong();
        probes.entrySet().removeIf(e -> now - e.getValue() > TimeUnit.SECONDS.toNanos(30));
        if (naturalAt != 0 && now - naturalAt > TimeUnit.SECONDS.toNanos(10)) naturalMs = Double.NaN;
        publish();
        try {
            int id;
            do { id = ThreadLocalRandom.current().nextInt(Integer.MIN_VALUE, -1); } while (probes.containsKey(id));
            Object packet = probe.packet(id);
            probes.put(id, now);
            // Starting from our context bypasses our outbound delay queue only.
            ctx.writeAndFlush(packet).addListener(f -> {
                if (!f.isSuccess() && ctx.channel().isActive()) fail("Latency probe write failed");
            });
        } catch (Exception ex) { fail("Latency probe failed: " + ex.getMessage()); }
    }
    @Override public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
        Integer id = probe.replyId(msg);
        if (id != null) {
            Long sent = probes.remove(id);
            if (sent != null) {
                long now = clock.getAsLong();
                // Old replies are consumed but cannot overwrite a more recent measurement.
                if (sent > naturalAt) {
                    naturalMs = (now - sent) / 1_000_000.0;
                    naturalAt = now;
                    publish();
                }
                ReferenceCountUtil.release(msg);
                return;
            }
        }
        enqueue(inbound, msg, null, false);
    }
    @Override public void channelReadComplete(ChannelHandlerContext ctx) { enqueue(inbound, null, null, true); }
    @Override public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
        String name = msg.getClass().getSimpleName();
        if (name.equals("ClientboundStartConfigurationPacket") || name.equals("ClientboundTransferPacket")
                || name.equals("ClientboundDisconnectPacket")) {
            suspended = true;
            refresh();
        }
        enqueue(outbound, msg, promise, false);
    }
    @Override public void flush(ChannelHandlerContext ctx) { enqueue(outbound, null, null, true); }
    private long delay() {
        boolean fresh = naturalAt != 0 && clock.getAsLong() - naturalAt <= TimeUnit.SECONDS.toNanos(10);
        return Latency.oneWayNanos(target.getAsInt(), naturalMs, enabled.getAsBoolean() && fresh && !suspended && !stopped);
    }
    private void enqueue(ArrayDeque<Event> queue, Object msg, ChannelPromise promise, boolean marker) {
        if (stopped || !ctx.channel().isActive()) {
            ReferenceCountUtil.release(msg);
            if (promise != null) promise.tryFailure(new ClosedChannelException());
            return;
        }
        if (inbound.size() + outbound.size() >= limit) {
            ReferenceCountUtil.release(msg);
            if (promise != null) promise.tryFailure(new IllegalStateException("PingEqualizer queue limit"));
            fail("Packet queue limit reached");
            ctx.close();
            return;
        }
        boolean in = queue == inbound;
        long due = Math.max(clock.getAsLong() + delay(), in ? lastIn : lastOut);
        if (in) lastIn = due; else lastOut = due;
        queue.addLast(new Event(due, msg, promise, marker));
        pump();
    }
    private void pump() {
        if (wakeup != null) { wakeup.cancel(false); wakeup = null; }
        drain(inbound, true, false);
        drain(outbound, false, false);
        long next = Math.min(inbound.isEmpty() ? Long.MAX_VALUE : inbound.peekFirst().due,
                             outbound.isEmpty() ? Long.MAX_VALUE : outbound.peekFirst().due);
        if (next != Long.MAX_VALUE) wakeup = ctx.executor().schedule(this::pump, Math.max(0, next - clock.getAsLong()), TimeUnit.NANOSECONDS);
    }
    private void drain(ArrayDeque<Event> queue, boolean in, boolean all) {
        while (!queue.isEmpty() && (all || queue.peekFirst().due <= clock.getAsLong())) {
            Event event = queue.removeFirst();
            if (event.marker) { if (in) ctx.fireChannelReadComplete(); else ctx.flush(); }
            else if (in) ctx.fireChannelRead(event.packet);
            else ctx.write(event.packet, event.promise);
        }
        if (queue.isEmpty()) { if (in) lastIn = 0; else lastOut = 0; }
    }
    /** Called on the event loop after a mode change. Disable immediately drains in FIFO order. */
    void refresh() {
        if (stopped) return;
        if (!enabled.getAsBoolean() || suspended) {
            if (wakeup != null) { wakeup.cancel(false); wakeup = null; }
            drain(inbound, true, true);
            drain(outbound, false, true);
            ctx.flush();
        }
        publish();
    }
    private void publish() {
        snapshot = new Snapshot(naturalMs, delay() / 500_000.0,
                naturalAt == 0 ? Long.MAX_VALUE : TimeUnit.NANOSECONDS.toMillis(clock.getAsLong() - naturalAt), !stopped, suspended);
    }
    private void fail(String reason) {
        suspended = true;
        refresh();
        failure.accept(reason);
    }
    @Override public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        stop(false);
        ctx.fireChannelInactive();
    }
    @Override public void handlerRemoved(ChannelHandlerContext ctx) { stop(ctx.channel().isActive()); }
    private void stop(boolean deliver) {
        if (stopped) return;
        stopped = true;
        if (wakeup != null) wakeup.cancel(false);
        if (probeTask != null) probeTask.cancel(false);
        if (deliver) {
            drain(inbound, true, true); drain(outbound, false, true); ctx.flush();
        } else {
            discard(inbound); discard(outbound);
        }
        probes.clear(); publish();
    }
    private void discard(ArrayDeque<Event> queue) {
        while (!queue.isEmpty()) {
            Event event = queue.removeFirst();
            ReferenceCountUtil.release(event.packet);
            if (event.promise != null) event.promise.tryFailure(new ClosedChannelException());
        }
    }
}
