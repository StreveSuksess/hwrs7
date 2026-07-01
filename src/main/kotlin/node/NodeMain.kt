package node

import network.TcpClient
import network.TcpServer
import protocol.Message
import raft.RaftNode
import storage.FileStorage
import java.util.concurrent.Executors
import java.util.logging.Level
import java.util.logging.Logger

fun main(args: Array<String>) {
    Logger.getLogger("").level = Level.INFO
    Logger.getLogger("network").level = Level.WARNING

    val params = parseArgs(args)
    val id = params["--id"] ?: error("--id required")
    val port = params["--port"]?.toInt() ?: error("--port required")
    val dataDir = params["--data-dir"] ?: "./data"
    val fsync = params["--fsync"] != "off"
    val peerStr = params["--peers"] ?: ""

    val peerMap: Map<String, Pair<String, Int>> = if (peerStr.isBlank()) emptyMap() else
        peerStr.split(",").associate { entry ->
            val eqIdx = entry.indexOf('=')
            val pid = entry.substring(0, eqIdx)
            val addr = entry.substring(eqIdx + 1)
            val colonIdx = addr.lastIndexOf(':')
            pid to Pair(addr.substring(0, colonIdx), addr.substring(colonIdx + 1).toInt())
        }

    val log = Logger.getLogger("NodeMain[$id]")
    log.info("Starting node $id on port $port, peers=${peerMap.keys.toList()}, fsync=$fsync")

    val storage = FileStorage(dataDir, id, fsync)
    val rpcPool = Executors.newCachedThreadPool { r -> Thread(r).also { it.isDaemon = true; it.name = "raft-rpc-$id" } }

    var nodeRef: RaftNode? = null

    val node = RaftNode(
        id = id,
        peers = peerMap.keys.toList(),
        storage = storage,
        sendFn = { to, msg ->
            val (host, p) = peerMap[to] ?: return@RaftNode
            val delayMs = nodeRef?.outDelayMs ?: 0L
            rpcPool.submit {
                try {
                    if (delayMs > 0) Thread.sleep(delayMs)
                    val resp = TcpClient.sendAndReceive(host, p, msg, timeoutMs = 1000) ?: return@submit
                    nodeRef?.handle(resp) {}
                } catch (_: InterruptedException) {}
            }
        }
    )
    nodeRef = node
    node.start()

    log.info("Node $id ready, serving on port $port")
    TcpServer(port) { msg, reply -> node.handle(msg, reply) }.serve()
}

private fun parseArgs(args: Array<String>): Map<String, String> {
    val result = mutableMapOf<String, String>()
    var i = 0
    while (i < args.size) {
        if (args[i].startsWith("--") && i + 1 < args.size) { result[args[i]] = args[i + 1]; i += 2 } else i++
    }
    return result
}
