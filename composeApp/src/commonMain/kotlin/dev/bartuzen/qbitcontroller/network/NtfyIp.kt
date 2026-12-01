package dev.bartuzen.qbitcontroller.network

import io.ktor.client.HttpClient
import io.ktor.client.plugins.HttpTimeout
import io.ktor.client.request.get
import io.ktor.client.request.parameter
import io.ktor.client.statement.bodyAsText
import io.ktor.http.isSuccess
import kotlinx.coroutines.CancellationException
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.longOrNull

sealed class NtfyLookup {
    data class Found(val ip: String) : NtfyLookup()
    data object NotFound : NtfyLookup()
    data object Failure : NtfyLookup()
}

/**
 * Reads the latest messages of the given ntfy topic and extracts the IP that follows `local=`.
 */
suspend fun lookupNtfyLocalIp(topicUrl: String): NtfyLookup {
    val client = HttpClient { install(HttpTimeout) { requestTimeoutMillis = 15_000 } }
    return try {
        val base = topicUrl.trim().trimEnd('/')
        val baseWithProtocol = if (base.contains("://")) base else "https://$base"
        val response = client.get("$baseWithProtocol/json") {
            parameter("poll", "1")
            parameter("since", "all")
        }
        if (response.status.isSuccess()) {
            parseNtfyLocalIp(response.bodyAsText())?.let { NtfyLookup.Found(it) } ?: NtfyLookup.NotFound
        } else {
            NtfyLookup.Failure
        }
    } catch (e: CancellationException) {
        throw e
    } catch (_: Exception) {
        NtfyLookup.Failure
    } finally {
        client.close()
    }
}

private val localIpRegex = Regex("""local=\s*(\d{1,3}(?:\.\d{1,3}){3})""")

/**
 * ntfy's `/json?poll=1` returns one JSON object per line. Picks the newest message containing `local=<ip>`.
 */
private fun parseNtfyLocalIp(body: String): String? = body.lineSequence()
    .filter { it.isNotBlank() }
    .mapNotNull { line ->
        val obj = runCatching { Json.parseToJsonElement(line).jsonObject }.getOrNull() ?: return@mapNotNull null
        if (obj["event"]?.jsonPrimitive?.contentOrNull != "message") return@mapNotNull null
        val text = obj["message"]?.jsonPrimitive?.contentOrNull ?: return@mapNotNull null
        val time = obj["time"]?.jsonPrimitive?.longOrNull ?: 0L
        localIpRegex.find(text)?.groupValues?.get(1)?.let { time to it }
    }
    .toList()
    .sortedBy { it.first }
    .lastOrNull()
    ?.second
