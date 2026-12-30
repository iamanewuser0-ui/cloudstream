package com.lagradost.cloudstream3.utils

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.launch
import java.io.BufferedInputStream
import java.io.BufferedOutputStream
import java.io.BufferedReader
import java.io.InputStreamReader
import java.io.OutputStream
import java.net.Inet4Address
import java.net.InetSocketAddress
import java.net.NetworkInterface
import java.net.ServerSocket
import java.net.Socket
import java.net.URL
import java.net.URLDecoder
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.util.Collections
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean

object DlnaStreamProxy {
    private data class ProxySession(
        val url: String,
        val headers: Map<String, String>,
        val mimeType: String
    )

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val sessions = ConcurrentHashMap<String, ProxySession>()
    private val running = AtomicBoolean(false)

    @Volatile
    private var serverSocket: ServerSocket? = null

    @Volatile
    private var boundPort: Int = 0

    fun registerStream(
        streamUrl: String,
        headers: Map<String, String> = emptyMap(),
        mimeType: String = "video/mp4"
    ): String? {
        val ip = getLocalIpv4Address() ?: return null
        val port = ensureStarted() ?: return null
        val sessionId = Integer.toHexString((streamUrl + System.nanoTime()).hashCode())

        val normalizedHeaders = LinkedHashMap<String, String>().apply {
            putAll(headers)
            putIfAbsent("User-Agent", "Mozilla/5.0 (Android 14; Mobile; rv:128.0) Gecko/128.0 Firefox/128.0")
        }

        sessions[sessionId] = ProxySession(
            url = streamUrl,
            headers = normalizedHeaders,
            mimeType = mimeType
        )

        val encodedMime = URLEncoder.encode(mimeType, StandardCharsets.UTF_8.name())
        return "http://$ip:$port/stream?id=$sessionId&mime=$encodedMime"
    }

    fun clearSessions() {
        sessions.clear()
    }

    fun stop() {
        running.set(false)
        try {
            serverSocket?.close()
        } catch (_: Exception) {
        }
        serverSocket = null
        boundPort = 0
        sessions.clear()
    }

    fun getLocalIpv4Address(): String? {
        return try {
            val interfaces = NetworkInterface.getNetworkInterfaces() ?: return null
            for (intf in Collections.list(interfaces)) {
                if (!intf.isUp || intf.isLoopback || intf.isVirtual) continue
                val name = intf.name.lowercase()
                if (name.contains("tun") || name.contains("dummy") || name.contains("rmnet")) continue

                for (addr in Collections.list(intf.inetAddresses)) {
                    if (!addr.isLoopbackAddress && addr is Inet4Address) {
                        return addr.hostAddress
                    }
                }
            }
            null
        } catch (_: Exception) {
            null
        }
    }

    private fun ensureStarted(): Int? {
        if (running.get() && serverSocket?.isClosed == false && boundPort > 0) {
            return boundPort
        }

        synchronized(this) {
            if (running.get() && serverSocket?.isClosed == false && boundPort > 0) {
                return boundPort
            }

            return try {
                val socket = ServerSocket()
                socket.reuseAddress = true
                socket.bind(InetSocketAddress(0))
                serverSocket = socket
                boundPort = socket.localPort
                running.set(true)

                scope.launch {
                    acceptLoop(socket)
                }
                boundPort
            } catch (_: Exception) {
                running.set(false)
                null
            }
        }
    }

    private fun acceptLoop(socket: ServerSocket) {
        while (running.get() && !socket.isClosed) {
            try {
                val client = socket.accept()
                scope.launch {
                    handleClient(client)
                }
            } catch (_: Exception) {
                if (!running.get()) break
            }
        }
    }

    private fun handleClient(client: Socket) {
        client.use { socket ->
            socket.soTimeout = 30_000
            val reader = BufferedReader(InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII))
            val requestLine = reader.readLine() ?: return
            val parts = requestLine.split(" ")
            if (parts.size < 2) return

            val method = parts[0].uppercase()
            val rawTarget = parts[1]

            val clientHeaders = LinkedHashMap<String, String>()
            while (true) {
                val line = reader.readLine() ?: break
                if (line.isEmpty()) break
                val idx = line.indexOf(':')
                if (idx > 0) {
                    val key = line.substring(0, idx).trim().lowercase()
                    val value = line.substring(idx + 1).trim()
                    clientHeaders[key] = value
                }
            }

            val query = rawTarget.substringAfter('?', "")
            val params = parseQuery(query)
            val sessionId = params["id"].orEmpty()
            val session = sessions[sessionId]

            if (session == null) {
                writeSimpleResponse(socket.getOutputStream(), 404, "Not Found", "Session not found")
                return
            }

            val targetUrl = when {
                rawTarget.startsWith("/segment") && params["u"] != null -> params["u"]!!
                else -> session.url
            }

            val isPlaylist = targetUrl.contains(".m3u8", ignoreCase = true) ||
                session.mimeType.contains("mpegurl", ignoreCase = true)

            if (isPlaylist && !rawTarget.startsWith("/segment")) {
                serveRewrittenPlaylist(socket.getOutputStream(), method, targetUrl, session, clientHeaders)
            } else {
                serveBinaryStream(socket.getOutputStream(), method, targetUrl, session, clientHeaders)
            }
        }
    }

    private fun serveRewrittenPlaylist(
        out: OutputStream,
        method: String,
        playlistUrl: String,
        session: ProxySession,
        clientHeaders: Map<String, String>
    ) {
        try {
            val conn = openUpstream(playlistUrl, session.headers, clientHeaders["range"])
            val code = conn.responseCode
            if (code !in 200..299) {
                writeSimpleResponse(out, code, "Upstream Error", "Failed to fetch playlist")
                conn.disconnect()
                return
            }

            val base = URL(playlistUrl)
            val bodyText = conn.inputStream.bufferedReader(StandardCharsets.UTF_8).use { it.readText() }
            conn.disconnect()

            val ip = getLocalIpv4Address() ?: "127.0.0.1"
            val port = boundPort

            val rewritten = bodyText.lineSequence().joinToString("\n") { line ->
                val trimmed = line.trim()
                if (trimmed.isEmpty() || trimmed.startsWith("#")) {
                    line
                } else {
                    val resolved = URL(base, trimmed).toString()
                    val encUrl = URLEncoder.encode(resolved, StandardCharsets.UTF_8.name())
                    val encId = URLEncoder.encode(
                        sessions.entries.firstOrNull { it.value === session }?.key.orEmpty(),
                        StandardCharsets.UTF_8.name()
                    )
                    "http://$ip:$port/segment?id=$encId&u=$encUrl"
                }
            }

            val bytes = rewritten.toByteArray(StandardCharsets.UTF_8)
            val headers = buildString {
                append("HTTP/1.1 200 OK\r\n")
                append("Content-Type: application/vnd.apple.mpegurl\r\n")
                append("Content-Length: ${bytes.size}\r\n")
                append("Access-Control-Allow-Origin: *\r\n")
                append("Connection: close\r\n\r\n")
            }

            val bos = BufferedOutputStream(out)
            bos.write(headers.toByteArray(StandardCharsets.US_ASCII))
            if (method != "HEAD") {
                bos.write(bytes)
            }
            bos.flush()
        } catch (e: Exception) {
            writeSimpleResponse(out, 502, "Bad Gateway", e.message ?: "Playlist proxy error")
        }
    }

    private fun serveBinaryStream(
        out: OutputStream,
        method: String,
        targetUrl: String,
        session: ProxySession,
        clientHeaders: Map<String, String>
    ) {
        var conn: java.net.HttpURLConnection? = null
        try {
            conn = openUpstream(targetUrl, session.headers, clientHeaders["range"])
            val code = conn.responseCode
            val stream = if (code in 200..299 || code == 206) conn.inputStream else conn.errorStream

            val contentType = conn.contentType
                ?: if (targetUrl.contains(".m3u8", ignoreCase = true)) "application/vnd.apple.mpegurl"
                else session.mimeType

            val contentLength = conn.contentLengthLong
            val contentRange = conn.getHeaderField("Content-Range")
            val acceptRanges = conn.getHeaderField("Accept-Ranges") ?: "bytes"

            val statusText = when (code) {
                200 -> "OK"
                206 -> "Partial Content"
                403 -> "Forbidden"
                404 -> "Not Found"
                else -> "Proxy Response"
            }

            val respHeaders = buildString {
                append("HTTP/1.1 $code $statusText\r\n")
                append("Content-Type: $contentType\r\n")
                if (contentLength >= 0) append("Content-Length: $contentLength\r\n")
                if (!contentRange.isNullOrBlank()) append("Content-Range: $contentRange\r\n")
                append("Accept-Ranges: $acceptRanges\r\n")
                append("Access-Control-Allow-Origin: *\r\n")
                append("Connection: close\r\n\r\n")
            }

            val bos = BufferedOutputStream(out)
            bos.write(respHeaders.toByteArray(StandardCharsets.US_ASCII))

            if (method != "HEAD" && stream != null) {
                BufferedInputStream(stream, 64 * 1024).use { input ->
                    val buffer = ByteArray(64 * 1024)
                    while (true) {
                        val read = input.read(buffer)
                        if (read == -1) break
                        bos.write(buffer, 0, read)
                    }
                }
            }
            bos.flush()
        } catch (e: Exception) {
            try {
                writeSimpleResponse(out, 502, "Bad Gateway", e.message ?: "Stream proxy error")
            } catch (_: Exception) {
            }
        } finally {
            conn?.disconnect()
        }
    }

    private fun openUpstream(
        urlStr: String,
        headers: Map<String, String>,
        rangeHeader: String?
    ): java.net.HttpURLConnection {
        val url = URL(urlStr)
        val conn = (url.openConnection() as java.net.HttpURLConnection).apply {
            instanceFollowRedirects = true
            connectTimeout = 15_000
            readTimeout = 30_000
            requestMethod = "GET"
            headers.forEach { (k, v) -> setRequestProperty(k, v) }
            if (!rangeHeader.isNullOrBlank()) {
                setRequestProperty("Range", rangeHeader)
            }
        }
        conn.connect()
        return conn
    }

    private fun writeSimpleResponse(out: OutputStream, code: Int, reason: String, body: String) {
        val bytes = body.toByteArray(StandardCharsets.UTF_8)
        val resp = "HTTP/1.1 $code $reason\r\n" +
            "Content-Type: text/plain; charset=utf-8\r\n" +
            "Content-Length: ${bytes.size}\r\n" +
            "Connection: close\r\n\r\n"
        val bos = BufferedOutputStream(out)
        bos.write(resp.toByteArray(StandardCharsets.US_ASCII))
        bos.write(bytes)
        bos.flush()
    }

    private fun parseQuery(query: String): Map<String, String> {
        if (query.isBlank()) return emptyMap()
        return query.split('&').mapNotNull { pair ->
            val idx = pair.indexOf('=')
            if (idx <= 0) null
            val k = URLDecoder.decode(pair.substring(0, idx), StandardCharsets.UTF_8.name())
            val v = URLDecoder.decode(pair.substring(idx + 1), StandardCharsets.UTF_8.name())
            k to v
        }.toMap()
    }
}
