package raft

import protocol.Message

internal fun RaftNode.startElection() {
    currentTerm++
    votedFor = id
    storage.saveMeta(currentTerm, votedFor)
    role = Role.CANDIDATE
    votesGranted.clear()
    votesGranted.add(id)
    log.info("[$id] starting election term=$currentTerm")
    val requestVote = Message.RequestVote(
        term = currentTerm,
        candidateId = id,
        lastLogIndex = raftLog.size,
        lastLogTerm = if (raftLog.isNotEmpty()) raftLog.last().term else 0,
    )
    val peersSnapshot = peers.toList()
    lock.unlock()
    try {
        electionTimer.reset()
        peersSnapshot.forEach { sendSafe(it, requestVote) }
    } finally {
        lock.lock()
    }
    if (peersSnapshot.isEmpty()) becomeLeader()
}

internal fun RaftNode.handleRequestVote(msg: Message.RequestVote, reply: (Message) -> Unit) {
    val myLastTerm = if (raftLog.isNotEmpty()) raftLog.last().term else 0
    val logOk = msg.lastLogTerm > myLastTerm ||
            (msg.lastLogTerm == myLastTerm && msg.lastLogIndex >= raftLog.size)
    val grant = msg.term >= currentTerm &&
            (votedFor == null || votedFor == msg.candidateId) &&
            logOk

    if (grant) {
        votedFor = msg.candidateId
        storage.saveMeta(currentTerm, votedFor)
        electionTimer.reset()
    }
    log.info("[$id] RequestVote from ${msg.candidateId} term=${msg.term} grant=$grant logOk=$logOk")
    reply(Message.RequestVoteResp(nodeId = id, term = currentTerm, voteGranted = grant))
}

internal fun RaftNode.handleRequestVoteResp(msg: Message.RequestVoteResp) {
    if (role != Role.CANDIDATE || msg.term != currentTerm) return
    if (msg.voteGranted) {
        votesGranted.add(msg.nodeId)
        log.info("[$id] vote from ${msg.nodeId}, total=${votesGranted.size}, need=$majority")
        if (votesGranted.size >= majority) becomeLeader()
    }
}
