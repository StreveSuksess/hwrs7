package network

import protocol.Message
import java.io.BufferedReader
import java.io.InputStreamReader
import java.io.PrintWriter
import java.net.InetSocketAddress
import java.net.Socket
import java.util.logging.Logger

object TcpClient {
    private val log = Logger.getLogger("TcpClient")

    fun send(host: String, port: Int, msg: Message, timeoutMs: Int = 2000) {
        try {
            Socket().use { sock ->
                sock.connect(InetSocketAddress(host, port), timeoutMs)
                sock.soTimeout = timeoutMs
                PrintWriter(sock.outputStream, true).println(Message.toJson(msg))
            }
        } catch (e: Exception) {
            log.fine("send to $host:$port failed: ${e.message}")
        }
    }

    fun sendAndReceive(host: String, port: Int, msg: Message, timeoutMs: Int = 2000): Message? {
        return try {
            Socket().use { sock ->
                sock.connect(InetSocketAddress(host, port), timeoutMs)
                sock.soTimeout = timeoutMs
                val writer = PrintWriter(sock.outputStream, true)
                val reader = BufferedReader(InputStreamReader(sock.inputStream))
                writer.println(Message.toJson(msg))
                val line = reader.readLine() ?: return null
                Message.parse(line)
            }
        } catch (e: Exception) {
            log.fine("sendAndReceive to $host:$port failed: ${e.message}")
            null
        }
    }
}
