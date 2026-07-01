package raft

import protocol.LogEntry
import protocol.Message

internal fun RaftNode.handleAppendEntries(msg: Message.AppendEntries, reply: (Message) -> Unit) {
    if (msg.term == currentTerm) {
        role = Role.FOLLOWER
        currentLeader = msg.leaderId
        electionTimer.reset()
    }

    val logOk = raftLog.size >= msg.prefixLen &&
            (msg.prefixLen == 0 || raftLog[msg.prefixLen - 1].term == msg.prefixTerm)

    if (msg.term == currentTerm && logOk) {
        appendEntriesLocal(msg.prefixLen, msg.leaderCommit, msg.suffix)
        reply(Message.AppendEntriesResp(nodeId = id, term = currentTerm, ack = msg.prefixLen + msg.suffix.size, success = true))
    } else {
        reply(Message.AppendEntriesResp(nodeId = id, term = currentTerm, ack = 0, success = false))
    }
}

internal fun RaftNode.appendEntriesLocal(prefixLen: Int, leaderCommit: Int, suffix: List<LogEntry>) {
    val firstConflict = (0 until minOf(raftLog.size - prefixLen, suffix.size))
        .firstOrNull { raftLog[prefixLen + it].term != suffix[it].term }
    if (firstConflict != null) {
        val cutAt = prefixLen + firstConflict
        repeat(raftLog.size - cutAt) { raftLog.removeAt(raftLog.size - 1) }
        storage.truncateLog(cutAt)
    }

    if (prefixLen + suffix.size > raftLog.size) {
        val newEntries = suffix.subList(raftLog.size - prefixLen, suffix.size)
        storage.appendLogBatch(newEntries)
        raftLog.addAll(newEntries)
    }

    electionTimer.refreshHeartbeat()

    if (leaderCommit > commitIndex) {
        val applyUpTo = minOf(leaderCommit, raftLog.size)
        for (i in commitIndex until applyUpTo) kv.apply(raftLog[i].command)
        commitIndex = applyUpTo
        lastApplied = applyUpTo
        log.info("[$id] commitIndex=$commitIndex logLen=${raftLog.size}")
    }
}

internal fun RaftNode.handleAppendEntriesResp(msg: Message.AppendEntriesResp) {
    if (msg.term != currentTerm || role != Role.LEADER) return
    if (msg.success && msg.ack >= (ackedLength[msg.nodeId] ?: 0)) {
        sentLength[msg.nodeId] = msg.ack
        ackedLength[msg.nodeId] = msg.ack
        commitLogEntries()
    } else if ((sentLength[msg.nodeId] ?: 0) > 0) {
        sentLength[msg.nodeId] = (sentLength[msg.nodeId] ?: 1) - 1
        val peer = msg.nodeId
        lock.unlock()
        try { replicateLog(peer) } finally { lock.lock() }
    }
}
