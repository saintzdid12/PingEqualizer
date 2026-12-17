package me.mpl.pingeq;

import io.netty.channel.Channel;
import org.bukkit.Bukkit;
import org.bukkit.command.*;
import org.bukkit.entity.Player;
import org.bukkit.event.*;
import org.bukkit.event.player.*;
import org.bukkit.plugin.java.JavaPlugin;
import java.util.*;
import java.util.concurrent.*;
import java.util.logging.Level;

public final class PingEqualizer extends JavaPlugin implements Listener, TabExecutor {
    private static final String HANDLER = "mpl_ping_equalizer";
    private record Connection(Channel channel, DelayHandler handler) {}
    private final Map<UUID, Connection> connections = new ConcurrentHashMap<>();
    private volatile boolean equalizing, running;
    private volatile int targetMs;
    private int queueLimit;
    private PaperConnection bridge;

    @Override public void onEnable() {
        saveDefaultConfig();
        if (!Bukkit.getMinecraftVersion().equals("1.21.11")) {
            getLogger().severe("This build supports Paper 1.21.11 only; leaving traffic unchanged.");
            Bukkit.getPluginManager().disablePlugin(this);
            return;
        }
        try { bridge = new PaperConnection(); }
        catch (ReflectiveOperationException ex) {
            getLogger().log(Level.SEVERE, "Paper network bridge unavailable; leaving traffic unchanged", ex);
            Bukkit.getPluginManager().disablePlugin(this);
            return;
        }
        readSettings();
        equalizing = getConfig().getBoolean("enabled", true);
        running = true;
        Objects.requireNonNull(getCommand("pingeq")).setExecutor(this);
        Objects.requireNonNull(getCommand("pingeq")).setTabCompleter(this);
        Bukkit.getPluginManager().registerEvents(this, this);
        Bukkit.getOnlinePlayers().forEach(this::attach);
        getLogger().info("Minimum RTT: " + targetMs + "ms. Equalization " + (equalizing ? "enabled" : "disabled") + ".");
    }
    private void readSettings() {
        int configured = getConfig().getInt("minimum-ping-ms", 50);
        targetMs = Math.clamp(configured, 0, 2000);
        queueLimit = Math.clamp(getConfig().getInt("max-queued-events", 8192), 256, 65536);
        if (configured != targetMs) getLogger().warning("minimum-ping-ms clamped to " + targetMs + "ms (allowed: 0-2000).");
    }
    @EventHandler(priority = EventPriority.MONITOR) public void join(PlayerJoinEvent event) { attach(event.getPlayer()); }
    @EventHandler(priority = EventPriority.MONITOR) public void quit(PlayerQuitEvent event) { detach(event.getPlayer().getUniqueId()); }
    private void attach(Player player) {
        UUID id = player.getUniqueId();
        String name = player.getName();
        try {
            Channel channel = bridge.channel(player);
            DelayHandler handler = new DelayHandler(() -> targetMs, () -> equalizing, queueLimit,
                new DelayHandler.Probe() {
                    public Object packet(int probeId) throws Exception { return bridge.ping(probeId); }
                    public Integer replyId(Object packet) throws Exception { return bridge.pongId(packet); }
                }, reason -> getLogger().warning(name + ": " + reason + "; equalization suspended for this connection."));
            channel.eventLoop().execute(() -> {
                if (!running || !channel.isActive()) return;
                try {
                    if (channel.pipeline().get("packet_handler") == null) throw new IllegalStateException("packet_handler missing");
                    channel.pipeline().addBefore("packet_handler", HANDLER, handler);
                    Connection connection = new Connection(channel, handler);
                    connections.put(id, connection);
                    channel.closeFuture().addListener(future -> connections.remove(id, connection));
                } catch (Exception ex) { getLogger().log(Level.WARNING, "Could not attach " + name + "; no delay applied", ex); }
            });
        } catch (ReflectiveOperationException | RuntimeException ex) {
            getLogger().log(Level.WARNING, "Could not attach " + name + "; no delay applied", ex);
        }
    }
    private void detach(UUID id) {
        Connection connection = connections.remove(id);
        if (connection == null) return;
        connection.channel.eventLoop().execute(() -> {
            if (connection.channel.pipeline().context(connection.handler) != null) connection.channel.pipeline().remove(connection.handler);
        });
    }
    @Override public void onDisable() {
        running = false;
        equalizing = false;
        new ArrayList<>(connections.keySet()).forEach(this::detach);
    }
    private boolean staff(CommandSender sender) {
        if (sender.hasPermission("pingeq.admin")) return true;
        sender.sendMessage("§cStaff only: you need pingeq.admin.");
        return false;
    }
    @Override public boolean onCommand(CommandSender sender, Command command, String label, String[] args) {
        if (args.length == 0) {
            sender.sendMessage("§b/pingeq status §7| §b/pingeq ping");
            if (sender.hasPermission("pingeq.admin")) sender.sendMessage("§b/pingeq enable §7| §bdisable §7| §bset <ms> §7| §bcheck <player>");
            return true;
        }
        String action = args[0].toLowerCase(Locale.ROOT);
        switch (action) {
            case "set" -> {
                if (!staff(sender)) return true;
                if (args.length != 2) { sender.sendMessage("§cUsage: /pingeq set <0-2000 ms>"); return true; }
                int value;
                try { value = Integer.parseInt(args[1]); }
                catch (NumberFormatException ex) { sender.sendMessage("§cEnter a whole number from 0 to 2000."); return true; }
                if (value < 0 || value > 2000) { sender.sendMessage("§cEnter a whole number from 0 to 2000."); return true; }
                targetMs = value;
                getConfig().set("minimum-ping-ms", value);
                saveConfig();
                connections.values().forEach(c -> c.channel.eventLoop().execute(c.handler::refresh));
                sender.sendMessage("§bMinimum ping set to §f" + targetMs + "ms§b. Saved; no restart needed."
                    + (equalizing ? "" : " §7Equalization is disabled; use /pingeq enable to apply it."));
            }
            case "enable", "disable" -> {
                if (!staff(sender)) return true;
                if (args.length != 1) { sender.sendMessage("§cUsage: /pingeq " + action); return true; }
                // Enabling also reloads the target, so config changes need no server restart.
                if (action.equals("enable")) { reloadConfig(); readSettings(); }
                equalizing = action.equals("enable");
                getConfig().set("enabled", equalizing);
                saveConfig();
                connections.values().forEach(c -> c.channel.eventLoop().execute(c.handler::refresh));
                sender.sendMessage("§bPingEqualizer §7" + (equalizing ? "enabled. Minimum: §f" + targetMs + "ms." : "disabled. Natural latency restored."));
            }
            case "status" -> {
                if (args.length != 1) { sender.sendMessage("§cUsage: /pingeq status"); return true; }
                int ready = 0, rising = 0, waiting = 0, failed = 0;
                for (Player p : Bukkit.getOnlinePlayers()) {
                    Connection c = connections.get(p.getUniqueId());
                    if (c == null || !c.channel.isActive() || !c.handler.snapshot().attached() || c.handler.snapshot().suspended()) { failed++; continue; }
                    DelayHandler.Snapshot s = c.handler.snapshot();
                    if (!Double.isFinite(s.naturalMs()) || s.sampleAgeMs() > 10_000) waiting++;
                    else { ready++; if (s.addedMs() > 0) rising++; }
                }
                sender.sendMessage("§bPingEqualizer: " + (equalizing ? "§aENABLED" : "§cDISABLED") + " §7| minimum §f" + targetMs + "ms");
                sender.sendMessage("§7Measured: §f" + ready + " §7| adding delay: §f" + rising + " §7| measuring: §f" + waiting + " §7| unavailable: §f" + failed);
                if (failed > 0) sender.sendMessage("§cSome connections are not being equalized. Staff: check the server log.");
                else if (equalizing && ready > 0) sender.sendMessage("§aWorking: active network handlers and recent latency measurements.");
                else if (equalizing) sender.sendMessage("§eWaiting for connected players and latency measurements.");
            }
            case "ping" -> {
                if (args.length != 1) { sender.sendMessage("§cUsage: /pingeq ping"); return true; }
                sender.sendMessage("§bPingEqualizer §7— natural + added → estimated effective RTT");
                if (Bukkit.getOnlinePlayers().isEmpty()) sender.sendMessage("§7No players online.");
                Bukkit.getOnlinePlayers().stream().sorted(Comparator.comparing(Player::getName)).forEach(p -> show(sender, p));
            }
            case "check" -> {
                if (!staff(sender)) return true;
                if (args.length != 2) { sender.sendMessage("§cUsage: /pingeq check <player>"); return true; }
                Player player = Bukkit.getPlayerExact(args[1]);
                if (player == null) sender.sendMessage("§cThat player is not online.");
                else {
                    show(sender, player);
                    Connection c = connections.get(player.getUniqueId());
                    if (c != null) {
                        DelayHandler.Snapshot s = c.handler.snapshot();
                        sender.sendMessage("§7Handler: §f" + (s.attached() && c.channel.isActive() ? "attached" : "inactive")
                            + " §7| state: §f" + (s.suspended() ? "suspended" : equalizing ? "enabled" : "disabled"));
                        if (Double.isFinite(s.naturalMs())) sender.sendMessage("§7Sample age: §f" + s.sampleAgeMs() + "ms §7| server-reported ping: §f" + player.getPing() + "ms");
                    }
                }
            }
            default -> sender.sendMessage("§cUnknown command. Use /pingeq for help.");
        }
        return true;
    }
    private void show(CommandSender sender, Player player) {
        Connection c = connections.get(player.getUniqueId());
        String prefix = "§f" + player.getName() + "§7: ";
        if (c == null || !c.channel.isActive() || !c.handler.snapshot().attached()) { sender.sendMessage(prefix + "§cUNAVAILABLE — no delay applied"); return; }
        DelayHandler.Snapshot s = c.handler.snapshot();
        if (s.suspended()) { sender.sendMessage(prefix + "§cSUSPENDED — no delay applied; reconnect and check server log"); return; }
        if (!Double.isFinite(s.naturalMs()) || s.sampleAgeMs() > 10_000) { sender.sendMessage(prefix + "§eMEASURING — no delay until a fresh sample arrives"); return; }
        double added = equalizing ? s.addedMs() : 0;
        sender.sendMessage(prefix + "§f" + ms(s.naturalMs()) + "ms §7+ §e" + ms(added) + "ms §7→ §a~" + ms(s.naturalMs() + added)
            + "ms §7(" + (!equalizing ? "disabled" : added > 0 ? "rising to minimum" : "no added delay") + ")");
    }
    private static String ms(double ms) { return String.format(Locale.ROOT, "%.1f", ms); }
    @Override public List<String> onTabComplete(CommandSender sender, Command command, String alias, String[] args) {
        List<String> choices = new ArrayList<>();
        if (args.length == 1) {
            choices.addAll(List.of("status", "ping"));
            if (sender.hasPermission("pingeq.admin")) choices.addAll(List.of("enable", "disable", "set", "check"));
        } else if (args.length == 2 && args[0].equalsIgnoreCase("check") && sender.hasPermission("pingeq.admin")) {
            Bukkit.getOnlinePlayers().forEach(p -> choices.add(p.getName()));
        }
        String prefix = args.length == 0 ? "" : args[args.length - 1].toLowerCase(Locale.ROOT);
        return choices.stream().filter(s -> s.toLowerCase(Locale.ROOT).startsWith(prefix)).sorted().toList();
    }
}
