package storage

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import protocol.LogEntry
import java.io.BufferedWriter
import java.io.File
import java.io.FileWriter
import java.io.RandomAccessFile
import java.nio.channels.FileChannel
import java.nio.charset.StandardCharsets
import java.nio.file.StandardOpenOption

class FileStorage(dataDir: String, nodeId: String, private val fsync: Boolean) : DurableState {
    private val dir = File(dataDir, nodeId).also { it.mkdirs() }
    private val metaFile = File(dir, "meta.json")
    private val logFile = File(dir, "log.jsonl")
    private val commitFile = File(dir, "commit.json")
    private val mapper = ObjectMapper().registerKotlinModule()

    override fun saveCommitIndex(commitIndex: Int) {
        commitFile.writeText(mapper.writeValueAsString(mapOf("commitIndex" to commitIndex)))
        if (fsync) sync(commitFile)
    }

    override fun readCommitIndex(): Int {
        if (!commitFile.exists()) return 0
        return mapper.readTree(commitFile.readText())["commitIndex"]?.asInt() ?: 0
    }

    override fun saveMeta(currentTerm: Int, votedFor: String?) {
        val map = mapOf("currentTerm" to currentTerm, "votedFor" to votedFor)
        metaFile.writeText(mapper.writeValueAsString(map))
        if (fsync) sync(metaFile)
    }

    override fun appendLog(entry: LogEntry) {
        logFile.appendText(mapper.writeValueAsString(entry) + "\n")
        if (fsync) sync(logFile)
    }

    override fun appendLogBatch(entries: List<LogEntry>) {
        if (entries.isEmpty()) return
        BufferedWriter(FileWriter(logFile, /* append = */ true)).use { w ->
            for (entry in entries) {
                w.write(mapper.writeValueAsString(entry))
                w.newLine()
            }
        }
        if (fsync) sync(logFile)
    }

    override fun truncateLog(length: Int) {
        if (length == 0) {
            logFile.writeText("")
            if (fsync) sync(logFile)
            return
        }
        if (!logFile.exists()) return
        var offset = 0L
        var count = 0
        logFile.forEachLine(StandardCharsets.UTF_8) { line ->
            if (count < length) {
                offset += line.toByteArray(StandardCharsets.UTF_8).size + 1L  // +1 for '\n'
                count++
            }
        }
        RandomAccessFile(logFile, "rw").use { raf ->
            raf.setLength(offset)
            if (fsync) raf.channel.force(true)
        }
    }

    override fun readAll(): Triple<Int, String?, List<LogEntry>> {
        val term: Int
        val votedFor: String?
        if (metaFile.exists()) {
            val meta = mapper.readTree(metaFile.readText())
            term = meta["currentTerm"]?.asInt() ?: 0
            votedFor = meta["votedFor"]?.takeIf { !it.isNull }?.asText()
        } else {
            term = 0; votedFor = null
        }
        val log = if (logFile.exists()) {
            logFile.readLines().filter { it.isNotBlank() }
                .map { mapper.readValue(it, LogEntry::class.java) }
        } else emptyList()
        return Triple(term, votedFor, log)
    }

    private fun sync(file: File) {
        FileChannel.open(file.toPath(), StandardOpenOption.WRITE).use { it.force(true) }
    }
}
