package raft

import protocol.LogEntry
import protocol.Message

internal fun RaftNode.handleClientPut(msg: Message.ClientPut, reply: (Message) -> Unit) {
    if (role != Role.LEADER) {
        reply(Message.ClientPutResp(msg.requestId, "NOT_LEADER", currentLeader))
        return
    }
    val entry = LogEntry(currentTerm, "put ${msg.key} ${msg.value}")
    raftLog.add(entry)
    storage.appendLog(entry)
    ackedLength[id] = raftLog.size
    pendingClients.add(PendingClient(msg.requestId, raftLog.size, reply))
    val peersSnapshot = peers.toList()
    lock.unlock()
    try { peersSnapshot.forEach { replicateLog(it) } } finally { lock.lock() }
}

internal fun RaftNode.handleClientGet(msg: Message.ClientGet, reply: (Message) -> Unit) {
    if (role != Role.LEADER) {
        reply(Message.ClientGetResp(msg.requestId, "NOT_LEADER", leaderHint = currentLeader))
        return
    }
    reply(Message.ClientGetResp(msg.requestId, "OK", value = kv.get(msg.key)))
}

internal fun RaftNode.commitLogEntries() {
    val maxAcked = allNodes.maxOfOrNull { ackedLength[it] ?: 0 } ?: return

    for (length in maxAcked downTo commitIndex + 1) {
        val ackCount = allNodes.count { (ackedLength[it] ?: 0) >= length }
        if (ackCount >= majority && raftLog[length - 1].term == currentTerm) {
            for (i in commitIndex until length) kv.apply(raftLog[i].command)
            commitIndex = length
            lastApplied = length
            log.info("[$id] COMMITTED commitIndex=$commitIndex term=$currentTerm")
            resolvePendingClients(length)
            break
        }
    }
}

internal fun RaftNode.resolvePendingClients(commitLen: Int) {
    val (resolved, remaining) = pendingClients.partition { it.commitLen <= commitLen }
    pendingClients.clear()
    pendingClients.addAll(remaining)
    lock.unlock()
    try { resolved.forEach { it.reply(Message.ClientPutResp(it.requestId, "OK")) } } finally { lock.lock() }
}
