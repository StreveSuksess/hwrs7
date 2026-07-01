package cli

import network.TcpClient
import protocol.Message
import java.io.File
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

private val NODES: Map<String, Pair<String, Int>> by lazy {
    val env = System.getenv("RAFT_PEERS")
        ?: "n1=localhost:8001,n2=localhost:8002,n3=localhost:8003,n4=localhost:8004,n5=localhost:8005"
    env.split(",").associate { entry ->
        val eqIdx = entry.indexOf('=')
        val id = entry.substring(0, eqIdx)
        val addr = entry.substring(eqIdx + 1)
        val colonIdx = addr.lastIndexOf(':')
        id to Pair(addr.substring(0, colonIdx), addr.substring(colonIdx + 1).toInt())
    }
}

fun main(args: Array<String>) {
    if (args.isEmpty()) { printHelp(); return }
    when (args[0]) {
        "put"    -> { if (args.size < 3) { println("Usage: put <key> <value>"); return }; cmdPut(args[1], args[2]) }
        "get"    -> { if (args.size < 2) { println("Usage: get <key>"); return }; cmdGet(args[1]) }
        "leader" -> cmdLeader()
        "status" -> cmdStatus()
        "logDump" -> {
            val nodeId = if (args.size > 2 && args[1] == "--node") args[2] else if (args.size == 2) args[1] else null
            cmdLogDump(nodeId)
        }
        "killNode"  -> { if (args.size < 2) { println("Usage: killNode <nodeId>"); return }; cmdKillNode(args[1]) }
        "startNode" -> { if (args.size < 2) { println("Usage: startNode <nodeId>"); return }; cmdStartNode(args[1]) }
        "partition" -> { if (args.size < 3) { println("Usage: partition <g1,g2,...> <g3,g4,...>"); return }; cmdPartition(args[1], args[2]) }
        "healPartition" -> cmdHealPartition()
        "setDelay" -> { if (args.size < 3) { println("Usage: setDelay <nodeId> <ms>"); return }; cmdSetDelay(args[1], args[2].toInt()) }
        "setElectionTimeout" -> { if (args.size < 3) { println("Usage: setElectionTimeout <minMs> <maxMs>"); return }; cmdSetElectionTimeout(args[1].toInt(), args[2].toInt()) }
        "bench"  -> cmdBench(args.drop(1).toTypedArray())
        else     -> printHelp()
    }
}

private fun findLeader(): Pair<String, Pair<String, Int>>? {
    data class Candidate(val id: String, val addr: Pair<String, Int>, val term: Int)
    val candidates = mutableListOf<Candidate>()
    for ((_, addr) in NODES) {
        val resp = TcpClient.sendAndReceive(addr.first, addr.second, Message.LeaderQuery) as? Message.LeaderQueryResp ?: continue
        val leaderId = resp.leaderId ?: continue
        val leaderAddr = NODES[leaderId] ?: continue
        candidates += Candidate(leaderId, leaderAddr, resp.term)
    }
    val best = candidates.maxByOrNull { it.term } ?: return null
    val check = TcpClient.sendAndReceive(best.addr.first, best.addr.second, Message.StatusQuery) as? Message.StatusQueryResp ?: return null
    if (check.role != "LEADER") return null
    return best.id to best.addr
}

private fun cmdPut(key: String, value: String) {
    var attempts = 0
    var target: Pair<String, Int>? = null
    while (attempts++ < 10) {
        if (target == null) {
            val leader = findLeader()
            if (leader == null) { System.err.println("No leader found, retrying..."); Thread.sleep(500); continue }
            target = leader.second
        }
        val reqId = UUID.randomUUID().toString()
        val resp = TcpClient.sendAndReceive(target.first, target.second, Message.ClientPut(reqId, key, value), timeoutMs = 5000) as? Message.ClientPutResp
        when (resp?.status) {
            "OK"         -> { println("OK"); return }
            "NOT_LEADER" -> target = resp!!.leaderHint?.let { NODES[it] }
            null         -> { System.err.println("Timeout, retrying..."); Thread.sleep(300); target = null }
            else         -> { println(resp.status); Thread.sleep(300); target = null }
        }
    }
    println("FAILED after $attempts attempts")
}

private fun cmdGet(key: String) {
    var attempts = 0
    var target: Pair<String, Int>? = null
    while (attempts++ < 10) {
        if (target == null) {
            val leader = findLeader()
            if (leader == null) { System.err.println("No leader found, retrying..."); Thread.sleep(500); continue }
            target = leader.second
        }
        val reqId = UUID.randomUUID().toString()
        val resp = TcpClient.sendAndReceive(target.first, target.second, Message.ClientGet(reqId, key), timeoutMs = 3000) as? Message.ClientGetResp
        when (resp?.status) {
            "OK"         -> { println(resp!!.value ?: "(null)"); return }
            "NOT_LEADER" -> target = resp!!.leaderHint?.let { NODES[it] }
            null         -> { System.err.println("Timeout, retrying..."); Thread.sleep(300); target = null }
            else         -> { println(resp.status); Thread.sleep(300); target = null }
        }
    }
    println("FAILED")
}

private fun cmdLeader() {
    var found = false
    for ((id, addr) in NODES) {
        val resp = TcpClient.sendAndReceive(addr.first, addr.second, Message.LeaderQuery) as? Message.LeaderQueryResp ?: continue
        println("$id thinks leader=${resp.leaderId ?: "unknown"} term=${resp.term}")
        found = true
    }
    if (!found) println("All nodes unreachable")
}

private fun cmdStatus() {
    println("%-6s %-10s %-6s %-12s %-10s".format("NodeId", "Role", "Term", "CommitIndex", "LogLength"))
    println("-".repeat(50))
    for ((id, addr) in NODES.entries.sortedBy { it.key }) {
        val resp = TcpClient.sendAndReceive(addr.first, addr.second, Message.StatusQuery) as? Message.StatusQueryResp
        if (resp != null) {
            println("%-6s %-10s %-6d %-12d %-10d".format(id, resp.role, resp.term, resp.commitIndex, resp.logLength))
        } else {
            println("%-6s %-10s".format(id, "UNREACHABLE"))
        }
    }
}

private fun cmdLogDump(nodeId: String?) {
    val targets = if (nodeId != null) listOf(nodeId) else NODES.keys.sorted()
    for (id in targets) {
        val addr = NODES[id]
        if (addr == null) { println("Unknown node: $id"); continue }
        val resp = TcpClient.sendAndReceive(addr.first, addr.second, Message.LogDump) as? Message.LogDumpResp
        if (resp == null) { println("$id: UNREACHABLE"); continue }
        println("=== $id (${resp.entries.size} entries) ===")
        resp.entries.forEach { e -> println("  [${e.index}] term=${e.term} cmd=${e.command}") }
    }
}

private fun cmdKillNode(nodeId: String) {
    val addr = NODES[nodeId] ?: run { println("Unknown node: $nodeId"); return }
    TcpClient.send(addr.first, addr.second, Message.Kill)
    println("KILL sent to $nodeId")
}

private fun cmdStartNode(nodeId: String) {
    val addr = NODES[nodeId] ?: run { println("Unknown node: $nodeId"); return }
    val peerStr = NODES.filter { it.key != nodeId }.entries
        .joinToString(",") { "${it.key}=${it.value.first}:${it.value.second}" }
    val dataDir = System.getenv("RAFT_DATA_DIR") ?: "./data"
    val fsync = System.getenv("RAFT_FSYNC") ?: "on"
    val cmd = listOf("java", "-jar", findNodeJar(), "--id", nodeId, "--port", addr.second.toString(), "--data-dir", dataDir, "--peers", peerStr, "--fsync", fsync)
    println("Starting: ${cmd.joinToString(" ")}")
    ProcessBuilder(cmd)
        .redirectOutput(File("/tmp/raft-$nodeId.log"))
        .redirectError(File("/tmp/raft-$nodeId-err.log"))
        .start()
    println("Started $nodeId (logs: /tmp/raft-$nodeId.log)")
}

private fun findNodeJar(): String =
    listOf("./build/libs/node.jar", "./node.jar").firstOrNull { File(it).exists() }
        ?: error("node.jar not found. Run: ./gradlew nodeJar")

private fun cmdPartition(g1: String, g2: String) {
    val group1 = g1.split(",").map { it.trim() }
    val group2 = g2.split(",").map { it.trim() }
    for (id in group1) {
        val addr = NODES[id] ?: continue
        val resp = TcpClient.sendAndReceive(addr.first, addr.second, Message.SetPartition(group2)) as? Message.AdminResp
        println("Partitioned $id from $group2: ${resp?.status ?: "TIMEOUT"}")
    }
    for (id in group2) {
        val addr = NODES[id] ?: continue
        val resp = TcpClient.sendAndReceive(addr.first, addr.second, Message.SetPartition(group1)) as? Message.AdminResp
        println("Partitioned $id from $group1: ${resp?.status ?: "TIMEOUT"}")
    }
}

private fun cmdHealPartition() {
    for ((id, addr) in NODES) {
        val resp = TcpClient.sendAndReceive(addr.first, addr.second, Message.Heal) as? Message.AdminResp
        println("Healed $id: ${resp?.status ?: "TIMEOUT"}")
    }
}

private fun cmdSetDelay(nodeId: String, ms: Int) {
    val addr = NODES[nodeId] ?: run { println("Unknown node: $nodeId"); return }
    val resp = TcpClient.sendAndReceive(addr.first, addr.second, Message.SetDelay(ms)) as? Message.AdminResp
    println("Set delay ${ms}ms on $nodeId: ${resp?.status ?: "TIMEOUT"}")
}

private fun cmdSetElectionTimeout(minMs: Int, maxMs: Int) {
    for ((id, addr) in NODES) {
        val resp = TcpClient.sendAndReceive(addr.first, addr.second, Message.SetElectionTimeout(minMs, maxMs)) as? Message.AdminResp
        println("Set election timeout [$minMs, $maxMs]ms on $id: ${resp?.status ?: "TIMEOUT"}")
    }
}

private fun cmdBench(args: Array<String>) {
    val params = parseArgs(args)
    val totalOps = params["--puts"]?.toInt() ?: 1000
    val threads = params["--threads"]?.toInt() ?: 10
    val readRatio = params["--read-ratio"]?.toDouble() ?: 0.0
    val part = params["--part"] ?: "A"
    val scenario = params["--scenario"] ?: "5live"
    val electionTimeoutLabel = params["--election-timeout-label"] ?: "150-300"
    val fsyncLabel = System.getenv("RAFT_FSYNC") ?: "on"

    println("Bench: ops=$totalOps threads=$threads readRatio=$readRatio part=$part scenario=$scenario")

    val latencies = CopyOnWriteArrayList<Long>()
    val errors = AtomicInteger(0)
    val completed = AtomicInteger(0)

    val leaderAddr = findLeader()?.second ?: run { println("NO_LEADER — aborting bench"); return }
    println("Leader: ${findLeader()?.first} at ${leaderAddr.first}:${leaderAddr.second}")

    val start = System.currentTimeMillis()
    val pool = Executors.newFixedThreadPool(threads)
    val currentLeaderAddr = AtomicReference(leaderAddr)

    repeat(totalOps) { i ->
        pool.submit {
            val t0 = System.currentTimeMillis()
            val reqId = UUID.randomUUID().toString()
            val isRead = readRatio > 0.0 && java.util.concurrent.ThreadLocalRandom.current().nextDouble() < readRatio
            var target = currentLeaderAddr.get()
            var lastResp: Message? = null

            for (attempt in 1..5) {
                val resp = if (isRead) {
                    TcpClient.sendAndReceive(target.first, target.second, Message.ClientGet(reqId, "bench-${i % 100}"), timeoutMs = 30000)
                } else {
                    TcpClient.sendAndReceive(target.first, target.second, Message.ClientPut(reqId, "bench-${i % 100}", i.toString()), timeoutMs = 30000)
                }
                lastResp = resp

                val status = when (resp) {
                    is Message.ClientPutResp -> resp.status
                    is Message.ClientGetResp -> resp.status
                    else -> null
                }
                val leaderHint = when (resp) {
                    is Message.ClientPutResp -> resp.leaderHint
                    is Message.ClientGetResp -> resp.leaderHint
                    else -> null
                }

                when (status) {
                    "OK" -> break
                    "NOT_LEADER" -> {
                        target = leaderHint?.let { NODES[it] } ?: (findLeader()?.second ?: target)
                        currentLeaderAddr.set(target)
                        Thread.sleep(50L * attempt)
                    }
                    else -> {
                        target = findLeader()?.second ?: target
                        currentLeaderAddr.set(target)
                        Thread.sleep(100L * attempt)
                    }
                }
            }

            val latency = System.currentTimeMillis() - t0
            val succeeded = when (val r = lastResp) {
                is Message.ClientPutResp -> r.status == "OK"
                is Message.ClientGetResp -> r.status == "OK"
                else -> false
            }
            if (succeeded) { latencies.add(latency); completed.incrementAndGet() } else errors.incrementAndGet()
        }
    }

    pool.shutdown()
    pool.awaitTermination(180, TimeUnit.SECONDS)

    val elapsed = System.currentTimeMillis() - start
    val sorted = latencies.sorted()
    val throughput = if (elapsed > 0) completed.get() * 1000.0 / elapsed else 0.0
    val avg = if (sorted.isNotEmpty()) sorted.average() else 0.0
    fun pct(p: Double) = if (sorted.isEmpty()) 0L else sorted[((sorted.size - 1) * p).toInt().coerceIn(0, sorted.size - 1)]

    println("\nResults: completed=${completed.get()} errors=${errors.get()} elapsed=${elapsed}ms")
    println("Throughput: ${"%.1f".format(throughput)} ops/s")
    println("Latency: avg=${"%.1f".format(avg)}ms p50=${pct(0.50)}ms p95=${pct(0.95)}ms p99=${pct(0.99)}ms")
    println("\nCSV: $part,$scenario,auto,$electionTimeoutLabel,$fsyncLabel,$threads,$totalOps,${"%.1f".format(throughput)},${"%.1f".format(avg)},${pct(0.50)},${pct(0.95)},${pct(0.99)},")
}

private fun parseArgs(args: Array<String>): Map<String, String> {
    val result = mutableMapOf<String, String>()
    var i = 0
    while (i < args.size) {
        if (args[i].startsWith("--") && i + 1 < args.size) { result[args[i]] = args[i + 1]; i += 2 } else i++
    }
    return result
}

private fun printHelp() {
    println("""
        Usage: cli <command> [args]

        KV Operations:
          put <key> <value>              Store a key-value pair
          get <key>                      Retrieve value for key

        Cluster Info:
          leader                         Show which node each peer thinks is leader
          status                         Show role/term/commitIndex/logLength for all nodes
          logDump [--node <id>]          Dump Raft log (all nodes or specific node)

        Fault Injection:
          killNode <nodeId>              Send KILL to node (process exits)
          startNode <nodeId>             Start a node via ProcessBuilder
          partition <g1,g2> <g3,g4,g5>  Create network partition between groups
          healPartition                  Remove all partitions
          setDelay <nodeId> <ms>         Add outbound delay in milliseconds
          setElectionTimeout <min> <max> Change election timeout on all nodes (ms)

        Benchmarking:
          bench [--puts N] [--threads T] [--read-ratio R]
                                         Load test (default: 1000 puts, 10 threads)

        Environment Variables:
          RAFT_PEERS    e.g. n1=localhost:8001,n2=localhost:8002,...
          RAFT_DATA_DIR data directory for startNode (default: ./data)
          RAFT_FSYNC    fsync mode for startNode (default: on)
    """.trimIndent())
}
