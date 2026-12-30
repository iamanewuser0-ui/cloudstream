package com.lagradost.cloudstream3.utils

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import java.io.OutputStreamWriter
import java.net.DatagramPacket
import java.net.HttpURLConnection
import java.net.InetAddress
import java.net.MulticastSocket
import java.net.SocketTimeoutException
import java.net.URL
import java.nio.charset.StandardCharsets
import java.util.concurrent.ConcurrentHashMap

data class DlnaDevice(
    val usn: String,
    val friendlyName: String,
    val location: String,
    val controlUrl: String
)

object DlnaManager {
    private const val SSDP_ADDRESS = "239.255.255.250"
    private const val SSDP_PORT = 1900
    private const val AV_TRANSPORT_TYPE = "urn:schemas-upnp-org:service:AVTransport:1"

    suspend fun discoverDevices(timeoutMs: Int = 3500): List<DlnaDevice> = withContext(Dispatchers.IO) {
        val locations = ConcurrentHashMap<String, String>()
        var socket: MulticastSocket? = null

        try {
            socket = MulticastSocket().apply {
                soTimeout = 700
                timeToLive = 4
            }

            val searchMsg = buildString {
                append("M-SEARCH * HTTP/1.1\r\n")
                append("HOST: $SSDP_ADDRESS:$SSDP_PORT\r\n")
                append("MAN: \"ssdp:discover\"\r\n")
                append("MX: 2\r\n")
                append("ST: $AV_TRANSPORT_TYPE\r\n\r\n")
            }

            val bytes = searchMsg.toByteArray(StandardCharsets.UTF_8)
            val group = InetAddress.getByName(SSDP_ADDRESS)
            socket.send(DatagramPacket(bytes, bytes.size, group, SSDP_PORT))

            val deadline = System.currentTimeMillis() + timeoutMs
            val buf = ByteArray(4096)

            while (System.currentTimeMillis() < deadline) {
                try {
                    val packet = DatagramPacket(buf, buf.size)
                    socket.receive(packet)
                    val response = String(packet.data, 0, packet.length, StandardCharsets.UTF_8)
                    val location = extractHeader(response, "LOCATION")
                    val usn = extractHeader(response, "USN") ?: location
                    if (!location.isNullOrBlank() && !usn.isNullOrBlank()) {
                        locations.putIfAbsent(usn, location.trim())
                    }
                } catch (_: SocketTimeoutException) {
                    // Continue until deadline
                }
            }
        } catch (_: Exception) {
        } finally {
            try {
                socket?.close()
            } catch (_: Exception) {
            }
        }

        val devices = mutableListOf<DlnaDevice>()
        for ((usn, location) in locations) {
            val device = fetchDeviceDescription(usn, location)
            if (device != null) {
                devices.add(device)
            }
        }
        devices.distinctBy { it.controlUrl }.sortedBy { it.friendlyName.lowercase() }
    }

    suspend fun castStream(
        device: DlnaDevice,
        streamUrl: String,
        title: String = "CloudStream",
        mimeType: String = "video/mp4"
    ): Result<Unit> = withContext(Dispatchers.IO) {
        try {
            stop(device)
            setAvTransportUri(device, streamUrl, title, mimeType).getOrThrow()
            play(device).getOrThrow()
            Result.success(Unit)
        } catch (e: Exception) {
            Result.failure(e)
        }
    }

    suspend fun setAvTransportUri(
        device: DlnaDevice,
        streamUrl: String,
        title: String,
        mimeType: String
    ): Result<Unit> = withContext(Dispatchers.IO) {
        val protocolInfo = "http-get:*:$mimeType:*"
        val didl = "&lt;DIDL-Lite xmlns=\"urn:schemas-upnp-org:metadata-1-0/DIDL-Lite/\" " +
            "xmlns:dc=\"http://purl.org/dc/elements/1.1/\" " +
            "xmlns:upnp=\"urn:schemas-upnp-org:metadata-1-0/upnp/\"&gt;" +
            "&lt;item id=\"0\" parentID=\"-1\" restricted=\"1\"&gt;" +
            "&lt;dc:title&gt;${escapeXml(title)}&lt;/dc:title&gt;" +
            "&lt;upnp:class&gt;object.item.videoItem&lt;/upnp:class&gt;" +
            "&lt;res protocolInfo=\"$protocolInfo\"&gt;${escapeXml(streamUrl)}&lt;/res&gt;" +
            "&lt;/item&gt;&lt;/DIDL-Lite&gt;"

        val body = """
            <?xml version="1.0" encoding="utf-8"?>
            <s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/">
              <s:Body>
                <u:SetAVTransportURI xmlns:u="$AV_TRANSPORT_TYPE">
                  <InstanceID>0</InstanceID>
                  <CurrentURI>${escapeXml(streamUrl)}</CurrentURI>
                  <CurrentURIMetaData>$didl</CurrentURIMetaData>
                </u:SetAVTransportURI>
              </s:Body>
            </s:Envelope>
        """.trimIndent()

        sendSoapAction(device.controlUrl, "$AV_TRANSPORT_TYPE#SetAVTransportURI", body)
    }

    suspend fun play(device: DlnaDevice): Result<Unit> = withContext(Dispatchers.IO) {
        val body = """
            <?xml version="1.0" encoding="utf-8"?>
            <s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/">
              <s:Body>
                <u:Play xmlns:u="$AV_TRANSPORT_TYPE">
                  <InstanceID>0</InstanceID>
                  <Speed>1</Speed>
                </u:Play>
              </s:Body>
            </s:Envelope>
        """.trimIndent()

        sendSoapAction(device.controlUrl, "$AV_TRANSPORT_TYPE#Play", body)
    }

    suspend fun pause(device: DlnaDevice): Result<Unit> = withContext(Dispatchers.IO) {
        val body = """
            <?xml version="1.0" encoding="utf-8"?>
            <s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/">
              <s:Body>
                <u:Pause xmlns:u="$AV_TRANSPORT_TYPE">
                  <InstanceID>0</InstanceID>
                </u:Pause>
              </s:Body>
            </s:Envelope>
        """.trimIndent()

        sendSoapAction(device.controlUrl, "$AV_TRANSPORT_TYPE#Pause", body)
    }

    suspend fun stop(device: DlnaDevice): Result<Unit> = withContext(Dispatchers.IO) {
        val body = """
            <?xml version="1.0" encoding="utf-8"?>
            <s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/">
              <s:Body>
                <u:Stop xmlns:u="$AV_TRANSPORT_TYPE">
                  <InstanceID>0</InstanceID>
                </u:Stop>
              </s:Body>
            </s:Envelope>
        """.trimIndent()

        sendSoapAction(device.controlUrl, "$AV_TRANSPORT_TYPE#Stop", body)
    }

    private fun fetchDeviceDescription(usn: String, location: String): DlnaDevice? {
        var conn: HttpURLConnection? = null
        return try {
            val baseUrl = URL(location)
            conn = (baseUrl.openConnection() as HttpURLConnection).apply {
                connectTimeout = 2500
                readTimeout = 2500
                requestMethod = "GET"
            }
            if (conn.responseCode !in 200..299) return null

            val xml = conn.inputStream.bufferedReader(StandardCharsets.UTF_8).use { it.readText() }
            if (!xml.contains(AV_TRANSPORT_TYPE)) return null

            val friendlyName = extractTag(xml, "friendlyName")
                ?.replace("&amp;", "&")
                ?.trim()
                ?: baseUrl.host

            val controlUrlRaw = extractAvTransportControlUrl(xml) ?: return null
            val controlUrl = URL(baseUrl, controlUrlRaw).toString()

            DlnaDevice(
                usn = usn,
                friendlyName = friendlyName,
                location = location,
                controlUrl = controlUrl
            )
        } catch (_: Exception) {
            null
        } finally {
            conn?.disconnect()
        }
    }

    private fun sendSoapAction(controlUrl: String, soapAction: String, xmlBody: String): Result<Unit> {
        var conn: HttpURLConnection? = null
        return try {
            val url = URL(controlUrl)
            conn = (url.openConnection() as HttpURLConnection).apply {
                connectTimeout = 5000
                readTimeout = 8000
                requestMethod = "POST"
                doOutput = true
                setRequestProperty("Content-Type", "text/xml; charset=\"utf-8\"")
                setRequestProperty("SOAPACTION", "\"$soapAction\"")
            }

            OutputStreamWriter(conn.outputStream, StandardCharsets.UTF_8).use { writer ->
                writer.write(xmlBody)
                writer.flush()
            }

            val code = conn.responseCode
            if (code in 200..299) {
                Result.success(Unit)
            } else {
                val err = conn.errorStream?.bufferedReader()?.use { it.readText() }.orEmpty()
                Result.failure(RuntimeException("SOAP HTTP $code: ${err.take(200)}"))
            }
        } catch (e: Exception) {
            Result.failure(e)
        } finally {
            conn?.disconnect()
        }
    }

    private fun extractHeader(response: String, headerName: String): String? {
        val target = headerName.lowercase()
        for (line in response.lineSequence()) {
            val idx = line.indexOf(':')
            if (idx > 0) {
                val k = line.substring(0, idx).trim().lowercase()
                if (k == target) {
                    return line.substring(idx + 1).trim()
                }
            }
        }
        return null
    }

    private fun extractTag(xml: String, tagName: String): String? {
        val regex = Regex("<(?:[a-zA-Z0-9_-]+:)?$tagName\\b[^>]*>(.*?)</(?:[a-zA-Z0-9_-]+:)?$tagName>", RegexOption.DOT_MATCHES_ALL)
        return regex.find(xml)?.groupValues?.getOrNull(1)
    }

    private fun extractAvTransportControlUrl(xml: String): String? {
        val serviceRegex = Regex("<(?:[a-zA-Z0-9_-]+:)?service\\b[^>]*>(.*?)</(?:[a-zA-Z0-9_-]+:)?service>", RegexOption.DOT_MATCHES_ALL)
        for (match in serviceRegex.findAll(xml)) {
            val serviceBlock = match.groupValues[1]
            val serviceType = extractTag(serviceBlock, "serviceType")?.trim()
            if (serviceType == AV_TRANSPORT_TYPE) {
                return extractTag(serviceBlock, "controlURL")?.trim()
            }
        }
        return null
    }

    private fun escapeXml(input: String): String =
        input.replace("&", "&amp;")
            .replace("<", "&lt;")
            .replace(">", "&gt;")
            .replace("\"", "&quot;")
            .replace("'", "&apos;")
}
