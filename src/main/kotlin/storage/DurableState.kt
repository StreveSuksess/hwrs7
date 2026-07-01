package storage

import protocol.LogEntry

interface DurableState {
    fun saveMeta(currentTerm: Int, votedFor: String?)
    fun appendLog(entry: LogEntry)
    fun appendLogBatch(entries: List<LogEntry>)
    fun truncateLog(length: Int)
    fun saveCommitIndex(commitIndex: Int)
    fun readCommitIndex(): Int
    fun readAll(): Triple<Int, String?, List<LogEntry>>
}
