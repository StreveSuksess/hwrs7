package protocol

import com.fasterxml.jackson.annotation.JsonInclude
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule

enum class MessageType {
    REQUEST_VOTE, REQUEST_VOTE_RESP,
    APPEND_ENTRIES, APPEND_ENTRIES_RESP,
    CLIENT_PUT, CLIENT_PUT_RESP,
    CLIENT_GET, CLIENT_GET_RESP,
    LEADER_QUERY, LEADER_QUERY_RESP,
    STATUS_QUERY, STATUS_QUERY_RESP,
    LOG_DUMP, LOG_DUMP_RESP,
    KILL, ADMIN_RESP,
    SET_PARTITION, HEAL, SET_DELAY, SET_ELECTION_TIMEOUT,
}

data class LogEntry(val term: Int, val command: String)
data class LogDumpEntry(val index: Int, val term: Int, val command: String)

@JsonInclude(JsonInclude.Include.NON_NULL)
sealed class Message {
    abstract val type: MessageType

    data class RequestVote(val term: Int, val candidateId: String, val lastLogIndex: Int, val lastLogTerm: Int) : Message() {
        override val type = MessageType.REQUEST_VOTE
    }
    data class RequestVoteResp(val nodeId: String, val term: Int, val voteGranted: Boolean) : Message() {
        override val type = MessageType.REQUEST_VOTE_RESP
    }
    data class AppendEntries(val term: Int, val leaderId: String, val prefixLen: Int, val prefixTerm: Int, val leaderCommit: Int, val suffix: List<LogEntry> = emptyList()) : Message() {
        override val type = MessageType.APPEND_ENTRIES
    }
    data class AppendEntriesResp(val nodeId: String, val term: Int, val ack: Int, val success: Boolean) : Message() {
        override val type = MessageType.APPEND_ENTRIES_RESP
    }

    data class ClientPut(val requestId: String, val key: String, val value: String) : Message() {
        override val type = MessageType.CLIENT_PUT
    }
    data class ClientGet(val requestId: String, val key: String) : Message() {
        override val type = MessageType.CLIENT_GET
    }

    data class ClientPutResp(val requestId: String, val status: String, val leaderHint: String? = null) : Message() {
        override val type = MessageType.CLIENT_PUT_RESP
    }
    data class ClientGetResp(val requestId: String, val status: String, val value: String? = null, val leaderHint: String? = null) : Message() {
        override val type = MessageType.CLIENT_GET_RESP
    }

    object LeaderQuery : Message() { override val type = MessageType.LEADER_QUERY }
    object StatusQuery : Message() { override val type = MessageType.STATUS_QUERY }
    object LogDump : Message() { override val type = MessageType.LOG_DUMP }
    object Kill : Message() { override val type = MessageType.KILL }
    object Heal : Message() { override val type = MessageType.HEAL }

    data class SetPartition(val blocked: List<String>) : Message() {
        override val type = MessageType.SET_PARTITION
    }
    data class SetDelay(val ms: Int) : Message() {
        override val type = MessageType.SET_DELAY
    }
    data class SetElectionTimeout(val minMs: Int, val maxMs: Int) : Message() {
        override val type = MessageType.SET_ELECTION_TIMEOUT
    }

    data class LeaderQueryResp(val nodeId: String, val leaderId: String?, val term: Int) : Message() {
        override val type = MessageType.LEADER_QUERY_RESP
    }
    data class StatusQueryResp(val nodeId: String, val role: String, val term: Int, val commitIndex: Int, val logLength: Int) : Message() {
        override val type = MessageType.STATUS_QUERY_RESP
    }
    data class LogDumpResp(val nodeId: String, val entries: List<LogDumpEntry>) : Message() {
        override val type = MessageType.LOG_DUMP_RESP
    }
    data class AdminResp(val status: String) : Message() {
        override val type = MessageType.ADMIN_RESP
    }

    companion object {
        private val mapper = ObjectMapper().registerKotlinModule()

        fun parse(json: String): Message {
            val tree = mapper.readTree(json)
            val msgType = MessageType.valueOf(tree["type"].asText())
            return when (msgType) {
                MessageType.REQUEST_VOTE        -> mapper.treeToValue(tree, RequestVote::class.java)
                MessageType.REQUEST_VOTE_RESP   -> mapper.treeToValue(tree, RequestVoteResp::class.java)
                MessageType.APPEND_ENTRIES      -> mapper.treeToValue(tree, AppendEntries::class.java)
                MessageType.APPEND_ENTRIES_RESP -> mapper.treeToValue(tree, AppendEntriesResp::class.java)
                MessageType.CLIENT_PUT          -> mapper.treeToValue(tree, ClientPut::class.java)
                MessageType.CLIENT_PUT_RESP     -> mapper.treeToValue(tree, ClientPutResp::class.java)
                MessageType.CLIENT_GET          -> mapper.treeToValue(tree, ClientGet::class.java)
                MessageType.CLIENT_GET_RESP     -> mapper.treeToValue(tree, ClientGetResp::class.java)
                MessageType.LEADER_QUERY        -> LeaderQuery
                MessageType.STATUS_QUERY        -> StatusQuery
                MessageType.LOG_DUMP            -> LogDump
                MessageType.KILL                -> Kill
                MessageType.HEAL                -> Heal
                MessageType.SET_PARTITION       -> mapper.treeToValue(tree, SetPartition::class.java)
                MessageType.SET_DELAY           -> mapper.treeToValue(tree, SetDelay::class.java)
                MessageType.SET_ELECTION_TIMEOUT -> mapper.treeToValue(tree, SetElectionTimeout::class.java)
                MessageType.LEADER_QUERY_RESP   -> mapper.treeToValue(tree, LeaderQueryResp::class.java)
                MessageType.STATUS_QUERY_RESP   -> mapper.treeToValue(tree, StatusQueryResp::class.java)
                MessageType.LOG_DUMP_RESP       -> mapper.treeToValue(tree, LogDumpResp::class.java)
                MessageType.ADMIN_RESP          -> mapper.treeToValue(tree, AdminResp::class.java)
            }
        }

        fun toJson(msg: Message): String = mapper.writeValueAsString(msg)
    }
}
