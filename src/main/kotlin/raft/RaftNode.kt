package raft

import kv.KVStateMachine
import protocol.LogDumpEntry
import protocol.LogEntry
import protocol.Message
import storage.DurableState
import java.util.concurrent.locks.ReentrantLock
import java.util.logging.Logger
import kotlin.concurrent.withLock

enum class Role { FOLLOWER, CANDIDATE, LEADER }

internal data class PendingClient(
    val requestId: String,
    val commitLen: Int,
    val reply: (Message) -> Unit,
)

class RaftNode(
    val id: String,
    val peers: List<String>,
    internal val storage: DurableState,
    internal val sendFn: (to: String, msg: Message) -> Unit,
    @Volatile internal var electionMinMs: Int = 150,
    @Volatile internal var electionMaxMs: Int = 300,
) {
    internal val log = Logger.getLogger("RaftNode[$id]")
    internal val lock = ReentrantLock()

    internal var currentTerm = 0
    internal var votedFor: String? = null
    internal val raftLog = mutableListOf<LogEntry>()

    internal var commitIndex = 0
    internal var lastApplied = 0
    internal var role = Role.FOLLOWER
    internal var currentLeader: String? = null
    internal val kv = KVStateMachine()

    internal val sentLength = mutableMapOf<String, Int>()
    internal val ackedLength = mutableMapOf<String, Int>()
    internal val pendingClients = mutableListOf<PendingClient>()

    internal val votesGranted = mutableSetOf<String>()

    @Volatile var outDelayMs: Long = 0
    internal val blockedPeers = mutableSetOf<String>()

    internal val allNodes: List<String> get() = listOf(id) + peers
    internal val majority: Int get() = (allNodes.size / 2) + 1

    internal val electionTimer = ElectionTimer(this)
    internal val heartbeatTimer = HeartbeatTimer(this)

    fun start() {
        val (term, voted, logEntries) = storage.readAll()
        val savedCommit = storage.readCommitIndex()

        lock.withLock {
            currentTerm = term
            votedFor = voted
            raftLog.addAll(logEntries)
            val safeCommit = minOf(savedCommit, raftLog.size)
            for (i in 0 until safeCommit) kv.apply(raftLog[i].command)
            commitIndex = safeCommit
            lastApplied = safeCommit
        }
        electionTimer.start()
    }

    fun setElectionTimeout(minMs: Int, maxMs: Int) = lock.withLock {
        electionMinMs = minMs; electionMaxMs = maxMs
    }

    fun handle(msg: Message, reply: (Message) -> Unit) {
        lock.withLock {
            applyTermRule(msg)
            dispatch(msg, reply)
        }
    }

    fun getStatus() = lock.withLock {
        mapOf("role" to role, "term" to currentTerm, "commitIndex" to commitIndex, "logLen" to raftLog.size, "leader" to currentLeader)
    }

    fun dumpLog() = lock.withLock { raftLog.toList() }

    private fun dispatch(msg: Message, reply: (Message) -> Unit) {
        when (msg) {
            is Message.RequestVote        -> handleRequestVote(msg, reply)
            is Message.RequestVoteResp    -> handleRequestVoteResp(msg)
            is Message.AppendEntries      -> handleAppendEntries(msg, reply)
            is Message.AppendEntriesResp  -> handleAppendEntriesResp(msg)
            is Message.ClientPut          -> handleClientPut(msg, reply)
            is Message.ClientGet          -> handleClientGet(msg, reply)
            is Message.LeaderQuery        -> reply(Message.LeaderQueryResp(id, currentLeader, currentTerm))
            is Message.StatusQuery        -> reply(Message.StatusQueryResp(id, role.name, currentTerm, commitIndex, raftLog.size))
            is Message.LogDump            -> reply(Message.LogDumpResp(id, raftLog.mapIndexed { i, e -> LogDumpEntry(i, e.term, e.command) }))
            is Message.Kill               -> { log.info("[$id] KILL received"); kotlin.system.exitProcess(0) }
            is Message.SetPartition       -> { blockedPeers.clear(); blockedPeers.addAll(msg.blocked); reply(Message.AdminResp("OK")) }
            is Message.Heal               -> { blockedPeers.clear(); reply(Message.AdminResp("OK")) }
            is Message.SetDelay           -> { outDelayMs = msg.ms.toLong(); reply(Message.AdminResp("OK")) }
            is Message.SetElectionTimeout -> { electionMinMs = msg.minMs; electionMaxMs = msg.maxMs; reply(Message.AdminResp("OK")) }
            else                          -> log.warning("[$id] unexpected message: ${msg.type}")
        }
    }

    private fun applyTermRule(msg: Message) {
        val msgTerm = when (msg) {
            is Message.RequestVote       -> msg.term
            is Message.RequestVoteResp   -> msg.term
            is Message.AppendEntries     -> msg.term
            is Message.AppendEntriesResp -> msg.term
            else                         -> return
        }
        if (msgTerm > currentTerm) stepDown(msgTerm)
    }

    internal fun stepDown(newTerm: Int) {
        currentTerm = newTerm
        votedFor = null
        role = Role.FOLLOWER
        currentLeader = null
        storage.saveMeta(currentTerm, null)
        heartbeatTimer.stop()
        electionTimer.reset()
    }

    internal fun becomeLeader() {
        role = Role.LEADER
        currentLeader = id
        for (peer in peers) { sentLength[peer] = raftLog.size; ackedLength[peer] = 0 }
        ackedLength[id] = raftLog.size
        log.info("[$id] became LEADER term=$currentTerm logLen=${raftLog.size}")
        val peersSnapshot = peers.toList()
        lock.unlock()
        try {
            heartbeatTimer.start()
            peersSnapshot.forEach { replicateLog(it) }
        } finally {
            lock.lock()
        }
    }

    internal fun replicateLog(peer: String) {
        val msg: Message
        lock.withLock {
            if (role != Role.LEADER || peer in blockedPeers) return
            val prefixLen = sentLength[peer] ?: raftLog.size
            msg = Message.AppendEntries(
                term = currentTerm,
                leaderId = id,
                prefixLen = prefixLen,
                prefixTerm = if (prefixLen > 0) raftLog[prefixLen - 1].term else 0,
                leaderCommit = commitIndex,
                suffix = raftLog.drop(prefixLen),
            )
        }
        sendSafe(peer, msg)
    }

    internal fun sendSafe(peer: String, msg: Message) {
        if (lock.withLock { peer in blockedPeers }) return
        try { sendFn(peer, msg) } catch (e: Exception) { log.fine("[$id] send to $peer failed: ${e.message}") }
    }
}
