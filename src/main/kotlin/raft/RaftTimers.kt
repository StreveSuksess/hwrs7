package raft

import kotlin.concurrent.withLock
import kotlin.random.Random

class ElectionTimer(private val node: RaftNode) {
    @Volatile private var lastHeartbeatNanos: Long = System.nanoTime()
    @Volatile private var thread: Thread? = null

    fun start() {
        lastHeartbeatNanos = System.nanoTime()
        if (thread != null) return
        thread = Thread(::run, "election-timer-${node.id}").also { it.isDaemon = true; it.start() }
    }

    fun reset() {
        lastHeartbeatNanos = System.nanoTime()
        start()
    }

    fun refreshHeartbeat() { lastHeartbeatNanos = System.nanoTime() }

    private fun run() {
        try {
            var lastSeen = lastHeartbeatNanos
            var timeoutMs = pickTimeout()
            while (!Thread.currentThread().isInterrupted) {
                Thread.sleep(20)
                val hb = lastHeartbeatNanos
                if (hb != lastSeen) { lastSeen = hb; timeoutMs = pickTimeout(); continue }
                val elapsed = (System.nanoTime() - hb) / 1_000_000
                if (elapsed < timeoutMs) continue
                val isLeader = node.lock.withLock { node.role == Role.LEADER }
                if (isLeader) {
                    Thread.sleep(100)
                    lastSeen = lastHeartbeatNanos
                } else {
                    node.lock.withLock { node.startElection() }
                    lastSeen = lastHeartbeatNanos
                    timeoutMs = pickTimeout()
                }
            }
        } catch (_: InterruptedException) {}
    }

    private fun pickTimeout(): Long {
        val (mn, mx) = node.lock.withLock { node.electionMinMs to node.electionMaxMs }
        return Random.nextLong(mn.toLong(), mx.toLong() + 1)
    }
}

class HeartbeatTimer(private val node: RaftNode) {
    @Volatile private var thread: Thread? = null

    fun start() {
        thread?.interrupt()
        thread = Thread(::run, "heartbeat-${node.id}").also { it.isDaemon = true; it.start() }
    }

    fun stop() { thread?.interrupt() }

    private fun run() {
        try {
            while (!Thread.currentThread().isInterrupted) {
                Thread.sleep(50)
                val isLeader = node.lock.withLock { node.role == Role.LEADER }
                if (isLeader) node.peers.forEach { node.replicateLog(it) }
            }
        } catch (_: InterruptedException) {}
    }
}
