package com.lagradost.cloudstream3.utils

import android.app.Activity
import android.app.AlertDialog
import android.app.ProgressDialog
import android.widget.Toast
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext

object DlnaCastHelper {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Main)

    @Volatile
    private var lastDevice: DlnaDevice? = null

    fun showCastDialog(
        activity: Activity,
        streamUrl: String,
        title: String = "CloudStream",
        referer: String? = null,
        headers: Map<String, String> = emptyMap(),
        userAgent: String? = null
    ) {
        if (activity.isFinishing || activity.isDestroyed) return

        val progress = ProgressDialog(activity).apply {
            setMessage("Scanning Wi-Fi for DLNA TVs...")
            setCancelable(true)
            show()
        }

        scope.launch {
            val devices = DlnaManager.discoverDevices()
            if (activity.isFinishing || activity.isDestroyed) return@launch
            progress.dismiss()

            if (devices.isEmpty()) {
                AlertDialog.Builder(activity)
                    .setTitle("No DLNA TV found")
                    .setMessage("Make sure your phone and TV are on the same Wi-Fi network and UPnP/DLNA is enabled.")
                    .setPositiveButton("Retry") { _, _ ->
                        showCastDialog(activity, streamUrl, title, referer, headers, userAgent)
                    }
                    .setNegativeButton("Close", null)
                    .show()
                return@launch
            }

            val names = devices.map { device ->
                if (device == lastDevice) "${device.friendlyName} (Last used)" else device.friendlyName
            }.toTypedArray()

            AlertDialog.Builder(activity)
                .setTitle("Cast to DLNA")
                .setItems(names) { _, which ->
                    val selected = devices[which]
                    lastDevice = selected
                    castToDevice(activity, selected, streamUrl, title, referer, headers, userAgent)
                }
                .setNegativeButton("Cancel", null)
                .show()
        }
    }

    fun castToDevice(
        activity: Activity,
        device: DlnaDevice,
        streamUrl: String,
        title: String = "CloudStream",
        referer: String? = null,
        headers: Map<String, String> = emptyMap(),
        userAgent: String? = null
    ) {
        val mergedHeaders = LinkedHashMap<String, String>().apply {
            putAll(headers)
            if (!referer.isNullOrBlank()) putIfAbsent("Referer", referer)
            if (!userAgent.isNullOrBlank()) putIfAbsent("User-Agent", userAgent)
        }

        val mimeType = detectMimeType(streamUrl)

        val progress = ProgressDialog(activity).apply {
            setMessage("Casting to ${device.friendlyName}...")
            setCancelable(false)
            show()
        }

        scope.launch {
            val proxyUrl = withContext(Dispatchers.IO) {
                DlnaStreamProxy.registerStream(
                    streamUrl = streamUrl,
                    headers = mergedHeaders,
                    mimeType = mimeType
                )
            }

            if (proxyUrl == null) {
                if (!activity.isFinishing && !activity.isDestroyed) {
                    progress.dismiss()
                    Toast.makeText(activity, "Could not detect local Wi-Fi IP", Toast.LENGTH_LONG).show()
                }
                return@launch
            }

            val result = DlnaManager.castStream(
                device = device,
                streamUrl = proxyUrl,
                title = title,
                mimeType = mimeType
            )

            if (activity.isFinishing || activity.isDestroyed) return@launch
            progress.dismiss()

            result.fold(
                onSuccess = {
                    Toast.makeText(activity, "Casting to ${device.friendlyName}", Toast.LENGTH_SHORT).show()
                },
                onFailure = { err ->
                    Toast.makeText(
                        activity,
                        "DLNA failed: ${err.message ?: "Unknown error"}",
                        Toast.LENGTH_LONG
                    ).show()
                }
            )
        }
    }

    private fun detectMimeType(url: String): String {
        val lower = url.lowercase()
        return when {
            lower.contains(".m3u8") -> "application/vnd.apple.mpegurl"
            lower.contains(".mkv") -> "video/x-matroska"
            lower.contains(".webm") -> "video/webm"
            lower.contains(".avi") -> "video/x-msvideo"
            else -> "video/mp4"
        }
    }
}
