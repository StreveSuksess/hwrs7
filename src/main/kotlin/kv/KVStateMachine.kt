package kv

class KVStateMachine {
    private val map = mutableMapOf<String, String>()

    fun apply(command: String) {
        val parts = command.split(" ", limit = 3)
        if (parts.size >= 3 && parts[0] == "put") {
            map[parts[1]] = parts[2]
        }
    }

    fun get(key: String): String? = map[key]
}
