package dev.bartuzen.qbitcontroller.ui.settings.addeditserver

import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import dev.bartuzen.qbitcontroller.data.ServerManager
import dev.bartuzen.qbitcontroller.model.ServerConfig
import dev.bartuzen.qbitcontroller.network.RequestManager
import dev.bartuzen.qbitcontroller.network.RequestResult
import dev.bartuzen.qbitcontroller.network.catchRequestError
import io.ktor.client.HttpClient
import io.ktor.client.plugins.HttpTimeout
import io.ktor.client.request.get
import io.ktor.client.request.parameter
import io.ktor.client.statement.bodyAsText
import io.ktor.http.isSuccess
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.launch
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.longOrNull

class AddEditServerViewModel(
    serverId: Int?,
    private val serverManager: ServerManager,
    private val requestManager: RequestManager,
) : ViewModel() {
    private val eventChannel = Channel<Event>()
    val eventFlow = eventChannel.receiveAsFlow()

    private val _isTesting = MutableStateFlow(false)
    val isTesting = _isTesting.asStateFlow()

    private val _isFetchingNtfy = MutableStateFlow(false)
    val isFetchingNtfy = _isFetchingNtfy.asStateFlow()

    private var testJob: Job? = null
    private var ntfyJob: Job? = null

    val serverConfig = serverId?.let { serverManager.getServer(it) }

    fun addServer(serverConfig: ServerConfig) = viewModelScope.launch {
        serverManager.addServer(serverConfig)
    }

    fun editServer(serverConfig: ServerConfig) = viewModelScope.launch {
        serverManager.editServer(serverConfig)
    }

    fun removeServer(serverId: Int) = viewModelScope.launch {
        serverManager.removeServer(serverId)
    }

    fun testConnection(serverConfig: ServerConfig) {
        testJob?.cancel()

        _isTesting.value = true
        val job = viewModelScope.launch {
            val result = catchRequestError(
                block = {
                    val service =
                        requestManager.buildTorrentService(serverConfig, requestManager.buildHttpClient(serverConfig))

                    val response = service.login(serverConfig.username ?: "", serverConfig.password ?: "")

                    val code = response.code
                    val body = response.body

                    when {
                        code in 200..<300 && (body == "Ok." || body == null) -> RequestResult.Success(Unit)
                        code == 403 -> RequestResult.Error.RequestError.Banned
                        body == "Fails." || code == 401 -> RequestResult.Error.RequestError.InvalidCredentials
                        else -> RequestResult.Error.RequestError.UnknownLoginResponse(body)
                    }
                },
            )

            when (result) {
                is RequestResult.Success -> {
                    eventChannel.send(Event.TestSuccess)
                }
                is RequestResult.Error -> {
                    eventChannel.send(Event.TestFailure(result))
                }
            }
        }

        job.invokeOnCompletion { e ->
            if (e !is CancellationException) {
                _isTesting.value = false
                testJob = null
            }
        }

        testJob = job
    }

    /**
     * Reads the latest messages of the given ntfy topic and extracts the IP that follows `local=`.
     */
    fun fetchNtfyIp(topicUrl: String) {
        ntfyJob?.cancel()

        _isFetchingNtfy.value = true
        val job = viewModelScope.launch {
            val client = HttpClient { install(HttpTimeout) { requestTimeoutMillis = 15_000 } }
            val event = try {
                val base = topicUrl.trim().trimEnd('/')
                val baseWithProtocol = if (base.contains("://")) base else "https://$base"
                val response = client.get("$baseWithProtocol/json") {
                    parameter("poll", "1")
                    parameter("since", "all")
                }
                if (response.status.isSuccess()) {
                    parseNtfyLocalIp(response.bodyAsText())?.let { Event.NtfyIpFound(it) } ?: Event.NtfyIpNotFound
                } else {
                    Event.NtfyFailure
                }
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                Event.NtfyFailure
            } finally {
                client.close()
            }
            eventChannel.send(event)
        }

        job.invokeOnCompletion { e ->
            if (e !is CancellationException) {
                _isFetchingNtfy.value = false
                ntfyJob = null
            }
        }

        ntfyJob = job
    }

    sealed class Event {
        data class TestFailure(val error: RequestResult.Error) : Event()
        data object TestSuccess : Event()
        data class NtfyIpFound(val ip: String) : Event()
        data object NtfyIpNotFound : Event()
        data object NtfyFailure : Event()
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
