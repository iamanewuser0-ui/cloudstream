package com.lagradost.cloudstream3.ui.player

import android.app.Activity
import com.lagradost.cloudstream3.utils.DlnaCastHelper
import com.lagradost.cloudstream3.utils.ExtractorLink

object PlayerDlnaBridge {
    fun castExtractorLink(
        activity: Activity,
        link: ExtractorLink,
        title: String = "CloudStream"
    ) {
        val uaHeader = link.headers["User-Agent"]
            ?: link.headers["user-agent"]

        DlnaCastHelper.showCastDialog(
            activity = activity,
            streamUrl = link.url,
            title = title,
            referer = link.referer,
            headers = link.headers,
            userAgent = uaHeader
        )
    }

    fun castRawStream(
        activity: Activity,
        streamUrl: String,
        title: String = "CloudStream",
        referer: String? = null,
        headers: Map<String, String> = emptyMap()
    ) {
        val uaHeader = headers["User-Agent"]
            ?: headers["user-agent"]

        DlnaCastHelper.showCastDialog(
            activity = activity,
            streamUrl = streamUrl,
            title = title,
            referer = referer,
            headers = headers,
            userAgent = uaHeader
        )
    }
}
