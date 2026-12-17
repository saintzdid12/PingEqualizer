# Paper runtime compatibility check

`PaperBridgeSmoke.java` checks the exact 1.21.11 packet constructors, pong accessor, CraftPlayer handle accessor, and connection field chain. It also exercises the delay handler with real probe packets on Paper's own Netty runtime.

The recorded [result](paper-smoke-result.txt) used official Paper **1.21.11 build 133** and **Netty 4.2.7.Final**. A simulated 10 ms baseline produced 40 ms of scheduled added RTT with a 50 ms minimum, split across incoming and outgoing traffic.

This is a compatibility harness, not a multiplayer test. It does not start a server, emulate a real client, certify an anticheat, or independently measure client-visible effective latency.

To rerun it, first build the plugin. Compile the harness with `target/classes`, a patched Paper 1.21.11 server jar, and that server's runtime libraries on the classpath. Then run `me.mpl.pingeq.PaperBridgeSmoke` with the same classpath and the compiled harness classes. The server artifacts are not included in this repository.
