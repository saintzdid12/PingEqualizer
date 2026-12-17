# PingEqualizer — Minimum Ping Equalization

Real gameplay latency equalization for **Paper 1.21.11 / Java 21**. Players below the minimum receive added delay; players already at or above it receive no added delay. No client mods, ProtocolLib, or other plugin dependencies are required. All players are included, including staff.

[Download the plugin](https://github.com/saintzdid12/PingEqualizer/releases/latest) · [Report an issue](https://github.com/saintzdid12/PingEqualizer/issues)

Fresh installs start **enabled with a 50 ms minimum round-trip latency**. A player measured at 10 ms receives approximately 40 ms of extra latency (20 ms each direction). A player measured at 75 ms receives no added delay. This delays actual gameplay packets, rather than changing the displayed ping number.

| Measured baseline | Minimum | Added delay | Estimated effective RTT |
| --- | --- | --- | --- |
| 10 ms | 50 ms | 40 ms | 50 ms |
| 35 ms | 50 ms | 15 ms | 50 ms |
| 50 ms | 50 ms | 0 ms | 50 ms |
| 75 ms | 50 ms | 0 ms | 75 ms |

## Install

1. Download [`PingEqualizer-1.0.0.jar`](https://github.com/saintzdid12/PingEqualizer/releases/latest/download/PingEqualizer-1.0.0.jar) and copy it into your Paper server's `plugins` folder.
2. Start/restart the server once to load the new plugin.
3. Run `/pingeq status`. Players are measured shortly after joining, then every two seconds.

**After installation, changing the minimum requires no restart:** `/pingeq set 75` applies a 75 ms minimum and saves it to `plugins/PingEqualizer/config.yml`.

## Commands

| Command | Access | Behavior |
| --- | --- | --- |
| `/pingeq status` | Everyone | Shows enabled state, minimum, measured players, players receiving added delay, and missing/suspended connections. |
| `/pingeq ping` | Everyone | Lists each online player's natural ping + added latency → estimated effective ping. |
| `/pingeq check <player>` | Staff | Checks one online player, handler state, sample age, and server-reported ping. |
| `/pingeq set <ms>` | Staff | Sets and saves the minimum immediately. Whole numbers from 0 to 2000. Does not enable an already disabled equalizer. |
| `/pingeq enable` | Staff | Enables equalization and reloads the minimum from config. |
| `/pingeq disable` | Staff | Restores natural latency and drains queued packets in order. |

Staff commands require **`pingeq.admin`**, granted to operators by default. There is no exemption command or bypass permission. The chosen minimum and enabled/disabled state persist across restarts.

## Configuration

Generated at `plugins/PingEqualizer/config.yml`:

```yaml
minimum-ping-ms: 50
enabled: true
max-queued-events: 8192
```

Use `/pingeq set <ms>` for immediate changes. After editing the file manually, run `/pingeq enable` to load the minimum. The queue limit is read when a player connects; reconnect players after re-enabling if you change it.

## Measurements and limits

Natural RTT is measured using vanilla ping/pong probes that bypass this plugin's delay queues. Normal keepalives and gameplay packets receive the added delay. The newest sample determines `max(0, minimum - natural RTT)`, divided equally across incoming and outgoing traffic. No server tick sleeps or blocking waits are used.

Effective ping in `/pingeq ping` is an **estimate from measured RTT and scheduled delay**, not an independently verified client-side measurement. Network jitter, client processing, server ticks and event-loop load prevent an exact millisecond guarantee. Tab-list/server-reported ping may update slowly and differ from this estimate. No artificial delay is applied before a measurement or when measurements become stale (over 10 seconds). Natural ping is sampled even while equalization is disabled.

After changing the minimum, previously queued packets keep their order; old delay can take up to one second to drain. Disable drains queues immediately. A protocol reconfiguration, transfer or disconnect drains queues and suspends equalization for that connection; reconnect to resume. Probe errors suspend equalization and log a warning. A bounded queue disconnects a player on overflow instead of dropping gameplay packets or buffering indefinitely.

Test with your actual clients, anticheat and any packet-manipulating plugins before competitive use. Client-controlled pong timing can affect measurements; this plugin cannot prove a client's true physical network latency. This build targets Mojang-mapped Paper 1.21.11 internals and rejects other Minecraft versions.

## Build and verification

With Maven 3.9+ and Java 21:

```sh
mvn -B -ntp verify
```

The jar is written to `target/PingEqualizer-1.0.0.jar`; provided Paper/Netty libraries are not bundled. GitHub Actions runs the build and automated tests on pushes and pull requests.

Validation performed:

- Ten automated Netty tests: bidirectional gameplay delay, no delay above the target, FIFO order after target changes, disable/re-enable, stale measurements, unrelated pong handling, queue overflow, buffer cleanup and handler removal.
- Compatibility smoke test with official Paper **1.21.11 build 133** and its **Netty 4.2.7** runtime: real ping/pong packet constructors, accessor, connection field chain, CraftPlayer handle accessor, and measured 10 ms + scheduled 40 ms delay in both directions.

- Live startup and command checks on **Paper 1.21.11 / Java 21**, including `/pingeq status` reporting enabled at 50 ms.

Full multiplayer timing and anticheat compatibility have **not** been certified. See [verification notes](verification/README.md) for the runtime harness and its limits.

## Reporting problems

Include your Paper build, Java version, plugin version, relevant errors, and `/pingeq status` output. For an affected player, include the staff-only `/pingeq check <player>` output. Remove credentials, tokens, and private player information before posting logs.
