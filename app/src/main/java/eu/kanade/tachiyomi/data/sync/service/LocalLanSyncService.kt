package eu.kanade.tachiyomi.data.sync.service

import android.content.Context
import android.net.nsd.NsdManager
import android.net.nsd.NsdServiceInfo
import android.net.wifi.WifiManager
import android.os.Build
import eu.kanade.domain.sync.SyncPreferences
import eu.kanade.tachiyomi.data.backup.models.Backup
import eu.kanade.tachiyomi.data.sync.SyncNotifier
import eu.kanade.tachiyomi.network.GET
import eu.kanade.tachiyomi.network.PUT
import eu.kanade.tachiyomi.network.await
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import kotlinx.serialization.protobuf.ProtoBuf
import logcat.LogPriority
import logcat.logcat
import okhttp3.Headers
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import uy.kohesive.injekt.Injekt
import uy.kohesive.injekt.api.get
import java.net.HttpURLConnection
import java.util.concurrent.TimeUnit

class LocalLanSyncService(
    context: Context,
    json: Json,
    syncPreferences: SyncPreferences,
    private val notifier: SyncNotifier,
    private val protoBuf: ProtoBuf = Injekt.get(),
) : SyncService(context, json, syncPreferences) {

    @Serializable
    data class PairingQrPayload(
        val v: Int = 1,
        val deviceId: String,
        val deviceName: String,
        val host: String,
        val pin: String,
    )

    @Serializable
    private data class PairRequest(
        val pin: String,
        val deviceId: String,
        val deviceName: String,
    )

    @Serializable
    private data class PairResponse(
        val deviceId: String,
        val deviceName: String,
        val authToken: String,
    )

    companion object {
        private const val SERVICE_TYPE = "_komikku-sync._tcp."
        private val client by lazy {
            OkHttpClient.Builder()
                .connectTimeout(5, TimeUnit.SECONDS)
                .readTimeout(30, TimeUnit.SECONDS)
                .writeTimeout(30, TimeUnit.SECONDS)
                .build()
        }

        suspend fun pairWithDesktop(
            hostUrl: String,
            pin: String,
            syncPreferences: SyncPreferences,
            json: Json = Json { ignoreUnknownKeys = true },
        ): Result<String> = withContext(Dispatchers.IO) {
            try {
                val normalizedHost = hostUrl.trim().trimEnd('/')
                val reqBody = json.encodeToString(
                    PairRequest.serializer(),
                    PairRequest(
                        pin = pin.trim(),
                        deviceId = syncPreferences.uniqueDeviceID(),
                        deviceName = "${Build.MANUFACTURER} ${Build.MODEL}".trim(),
                    ),
                ).toRequestBody("application/json".toMediaType())

                val request = Request.Builder()
                    .url("$normalizedHost/api/local-sync/pair")
                    .post(reqBody)
                    .build()

                val response = client.newCall(request).await()
                val bodyText = response.body.string()
                if (!response.isSuccessful) {
                    return@withContext Result.failure(
                        IllegalStateException("Pairing rejected (HTTP ${response.code}): $bodyText"),
                    )
                }

                val parsed = json.decodeFromString(PairResponse.serializer(), bodyText)
                syncPreferences.localLanDeviceId().set(parsed.deviceId)
                syncPreferences.localLanDeviceName().set(parsed.deviceName)
                syncPreferences.localLanAuthToken().set(parsed.authToken)
                syncPreferences.localLanLastHost().set(normalizedHost)

                // Enable smooth automatic sync triggers on first pairing if none are active
                val triggers = syncPreferences.getSyncTriggerOptions()
                if (!triggers.anyEnabled()) {
                    syncPreferences.setSyncTriggerOptions(
                        triggers.copy(
                            syncOnChapterRead = true,
                            syncOnAppStart = true,
                            syncOnAppResume = true,
                        ),
                    )
                }

                Result.success(parsed.deviceName)
            } catch (e: Exception) {
                Result.failure(e)
            }
        }
    }

    override suspend fun doSync(syncData: SyncData): Backup? {
        val token = syncPreferences.localLanAuthToken().get()
        if (token.isBlank()) {
            notifier.showSyncError("Not paired with Komikku Desktop yet.")
            return null
        }

        return try {
            val baseUrl = resolveDesktopUrl()
                ?: throw IllegalStateException("Komikku Desktop not found on local Wi-Fi")

            val (remoteData, etag) = pullSyncData(baseUrl, token)
            val dataToPush = if (remoteData != null) {
                mergeSyncData(syncData, remoteData)
            } else {
                syncData
            }

            pushAndReceiveMerged(baseUrl, token, dataToPush, etag)
        } catch (e: Exception) {
            if (e is CancellationException) throw e
            logcat(LogPriority.ERROR) { "Local LAN sync failed: ${e.message}" }
            notifier.showSyncError(e.message)
            null
        }
    }

    private suspend fun resolveDesktopUrl(): String? {
        val targetDeviceId = syncPreferences.localLanDeviceId().get()
        val discovered = discoverViaNsd(targetDeviceId)
        if (discovered != null) {
            syncPreferences.localLanLastHost().set(discovered)
            return discovered
        }

        val lastHost = syncPreferences.localLanLastHost().get().trim().trimEnd('/')
        if (lastHost.isBlank()) return null

        // Verify cached host is reachable on current LAN/hotspot
        return withContext(Dispatchers.IO) {
            try {
                val res = client.newCall(GET("$lastHost/api/local-sync/ping")).await()
                res.close()
                if (res.isSuccessful) lastHost else null
            } catch (_: Exception) {
                null
            }
        }
    }

    @Suppress("DEPRECATION")
    private suspend fun discoverViaNsd(targetDeviceId: String): String? = withTimeoutOrNull(2500L) {
        val result = CompletableDeferred<String?>()
        val nsd = context.getSystemService(Context.NSD_SERVICE) as? NsdManager
        if (nsd == null) {
            result.complete(null)
            return@withTimeoutOrNull result.await()
        }

        val wifi = context.applicationContext.getSystemService(Context.WIFI_SERVICE) as? WifiManager
        val lock = wifi?.createMulticastLock("komikku_local_sync")?.apply {
            setReferenceCounted(true)
            acquire()
        }

        lateinit var discoveryListener: NsdManager.DiscoveryListener
        discoveryListener = object : NsdManager.DiscoveryListener {
            override fun onDiscoveryStarted(regType: String) {}
            override fun onServiceFound(serviceInfo: NsdServiceInfo) {
                if (!serviceInfo.serviceType.contains("komikku-sync")) return
                nsd.resolveService(
                    serviceInfo,
                    object : NsdManager.ResolveListener {
                        override fun onResolveFailed(info: NsdServiceInfo, errorCode: Int) {}
                        override fun onServiceResolved(info: NsdServiceInfo) {
                            val txtId = info.attributes["device_id"]?.toString(Charsets.UTF_8)
                            if (targetDeviceId.isBlank() || txtId == null || txtId == targetDeviceId) {
                                val host = info.host?.hostAddress ?: return
                                val formattedHost = if (host.contains(":")) "[$host]" else host
                                result.complete("http://$formattedHost:${info.port}")
                            }
                        }
                    },
                )
            }

            override fun onServiceLost(serviceInfo: NsdServiceInfo) {}
            override fun onDiscoveryStopped(serviceType: String) {}
            override fun onStartDiscoveryFailed(serviceType: String, errorCode: Int) {
                result.complete(null)
            }
            override fun onStopDiscoveryFailed(serviceType: String, errorCode: Int) {}
        }

        try {
            nsd.discoverServices(SERVICE_TYPE, NsdManager.PROTOCOL_DNS_SD, discoveryListener)
            result.await()
        } finally {
            try {
                nsd.stopServiceDiscovery(discoveryListener)
            } catch (_: Exception) {
            }
            try {
                if (lock?.isHeld == true) lock.release()
            } catch (_: Exception) {
            }
        }
    }

    private suspend fun pullSyncData(baseUrl: String, token: String): Pair<SyncData?, String> {
        val headersBuilder = Headers.Builder().add("X-Device-Token", token)
        val lastETag = syncPreferences.lastSyncEtag().get()
        if (lastETag.isNotBlank()) {
            headersBuilder.add("If-None-Match", lastETag)
        }

        val response = client.newCall(
            GET(url = "$baseUrl/api/local-sync/content", headers = headersBuilder.build()),
        ).await()

        response.use { res ->
            if (res.code == HttpURLConnection.HTTP_NOT_MODIFIED) {
                return Pair(null, lastETag)
            }
            if (!res.isSuccessful) {
                throw IllegalStateException("Pull failed: HTTP ${res.code}")
            }
            val etag = res.header("ETag").orEmpty()
            val bytes = res.body.bytes()
            if (bytes.isEmpty()) {
                return Pair(null, etag)
            }
            val backup = protoBuf.decodeFromByteArray(Backup.serializer(), bytes)
            return Pair(SyncData(backup = backup), etag)
        }
    }

    private suspend fun pushAndReceiveMerged(
        baseUrl: String,
        token: String,
        syncData: SyncData,
        previousEtag: String,
    ): Backup? {
        val backup = syncData.backup ?: return null
        val bytes = protoBuf.encodeToByteArray(Backup.serializer(), backup)
        val headers = Headers.Builder()
            .add("X-Device-Token", token)
            .add("X-Device-ID", syncPreferences.uniqueDeviceID())
            .apply {
                if (previousEtag.isNotBlank()) add("If-Match", previousEtag)
            }
            .build()

        val response = client.newCall(
            PUT(
                url = "$baseUrl/api/local-sync/content",
                headers = headers,
                body = bytes.toRequestBody("application/octet-stream".toMediaType()),
            ),
        ).await()

        response.use { res ->
            if (!res.isSuccessful) {
                throw IllegalStateException("Push failed: HTTP ${res.code}")
            }
            val newEtag = res.header("ETag").orEmpty()
            if (newEtag.isNotBlank()) {
                syncPreferences.lastSyncEtag().set(newEtag)
            }
            val mergedBytes = res.body.bytes()
            return if (mergedBytes.isNotEmpty()) {
                protoBuf.decodeFromByteArray(Backup.serializer(), mergedBytes)
            } else {
                backup
            }
        }
    }
}
