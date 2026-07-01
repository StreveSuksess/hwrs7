package network

import protocol.Message
import java.io.BufferedReader
import java.io.InputStreamReader
import java.io.PrintWriter
import java.net.ServerSocket
import java.net.Socket
import java.util.logging.Logger

class TcpServer(
    private val port: Int,
    private val handler: (msg: Message, reply: (Message) -> Unit) -> Unit
) {
    private val log = Logger.getLogger("TcpServer:$port")

    fun serve() {
        val server = ServerSocket()
        server.reuseAddress = true
        server.bind(java.net.InetSocketAddress(port))
        log.info("Listening on port $port")
        while (true) {
            val conn = server.accept()
            Thread { handleConn(conn) }.also { it.isDaemon = true }.start()
        }
    }

    private fun handleConn(conn: Socket) {
        conn.use {
            val reader = BufferedReader(InputStreamReader(conn.inputStream))
            val writer = PrintWriter(conn.outputStream, true)
            try {
                var line: String?
                while (reader.readLine().also { line = it } != null) {
                    val msg = Message.parse(line!!)
                    handler(msg) { reply -> writer.println(Message.toJson(reply)) }
                }
            } catch (e: Exception) {
                log.fine("Connection closed: ${e.message}")
            }
        }
    }
}
