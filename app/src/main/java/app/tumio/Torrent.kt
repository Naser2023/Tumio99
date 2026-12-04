package app.tumio

import android.content.Context
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withContext
import org.libtorrent4j.Priority
import org.libtorrent4j.SessionManager
import org.libtorrent4j.Sha1Hash
import org.libtorrent4j.TorrentFlags
import org.libtorrent4j.TorrentHandle
import org.libtorrent4j.TorrentInfo
import org.libtorrent4j.swig.torrent_flags_t
import java.io.File
import java.io.IOException
import java.io.RandomAccessFile
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import kotlin.coroutines.coroutineContext

class TorrentException(msg: String) : Exception(msg)

/**
 * Streams a torrent while it downloads: libtorrent4j fetches pieces sequentially (plus deadlines near the
 * playback position) and a tiny local HTTP server exposes the chosen video file with Range support,
 * so ExoPlayer (or an external player) can play it from http://127.0.0.1:<port>/video.
 */
object Torrents {
    private var session: SessionManager? = null
    private var server: ServerSocket? = null
    private var saveDir: File? = null
    @Volatile private var handle: TorrentHandle? = null
    @Volatile private var generation = 0

    private val VIDEO_EXT = listOf("mkv", "mp4", "avi", "mov", "webm", "m4v", "ts", "wmv", "mpg", "mpeg")

    private fun session(): SessionManager = session ?: SessionManager().also { it.start(); session = it }

    private fun isVideo(path: String) = VIDEO_EXT.contains(path.substringAfterLast('.', "").lowercase())

    private fun mime(path: String) = when (path.substringAfterLast('.', "").lowercase()) {
        "mp4", "m4v" -> "video/mp4"
        "mkv" -> "video/x-matroska"
        "webm" -> "video/webm"
        "avi" -> "video/x-msvideo"
        "mov" -> "video/quicktime"
        else -> "application/octet-stream"
    }

    suspend fun open(ctx: Context, s: Stream, status: (String) -> Unit): String = withContext(Dispatchers.IO) {
        stop()
        val gen = ++generation
        val hash = s.infoHash ?: throw TorrentException("Not a torrent stream")
        val root = File(ctx.cacheDir, "torrent").also { it.deleteRecursively(); it.mkdirs() }
        saveDir = root
        val sm = session()

        status("Connecting to peers...")
        sm.download(Parse.magnet(hash, s.title, s.sources), root, torrent_flags_t())

        var h: TorrentHandle? = null
        val t0 = System.currentTimeMillis()
        while (h == null) {
            coroutineContext.ensureActive()
            h = sm.find(Sha1Hash(hash).swig())
            if (h == null) {
                if (System.currentTimeMillis() - t0 > 15_000) throw TorrentException("Could not start the torrent")
                delay(300)
            }
        }
        handle = h

        var ti: TorrentInfo? = null
        while (ti == null) {
            coroutineContext.ensureActive()
            val st = h.status()
            if (st.hasMetadata()) ti = h.torrentFile()
            else {
                status("Fetching torrent info... peers: ${st.numPeers()}")
                if (System.currentTimeMillis() - t0 > 90_000) throw TorrentException("No peers found (timed out). Try another source.")
                delay(500)
            }
        }

        val fs = ti.files()
        val n = fs.numFiles()
        val idx = s.fileIdx?.takeIf { it in 0 until n }
            ?: (0 until n).filter { isVideo(fs.filePath(it)) }.maxByOrNull { fs.fileSize(it) }
            ?: throw TorrentException("No video file found in this torrent")
        val relPath = fs.filePath(idx)
        val size = fs.fileSize(idx)
        val absOffset = fs.fileOffset(idx)
        val pieceLen = ti.pieceLength()
        val numPieces = ti.numPieces()

        for (i in 0 until n) h.filePriority(i, if (i == idx) Priority.DEFAULT else Priority.IGNORE)
        h.setFlags(TorrentFlags.SEQUENTIAL_DOWNLOAD)

        val firstPiece = (absOffset / pieceLen).toInt()
        val lastPiece = ((absOffset + size - 1) / pieceLen).toInt()
        val headCount = ((3L * 1024 * 1024 + pieceLen - 1) / pieceLen).toInt().coerceAtLeast(1)
        val head = (firstPiece..minOf(firstPiece + headCount - 1, lastPiece)).toList()
        head.forEachIndexed { i, p -> h.setPieceDeadline(p, 100 + i * 150) }
        h.setPieceDeadline(lastPiece, 500) // many MP4s keep their index at the end

        val ss = ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"))
        server = ss
        val file = File(root, relPath)
        val mimeType = mime(relPath)
        Thread {
            while (!ss.isClosed && gen == generation) {
                val sock = try { ss.accept() } catch (e: IOException) { break }
                Thread { runCatching { serve(sock, file, size, absOffset, pieceLen, numPieces, h, mimeType, gen) } }.start()
            }
        }.start()

        while (!head.all { h.havePiece(it) }) {
            coroutineContext.ensureActive()
            val st = h.status()
            val done = head.count { h.havePiece(it) } * 100 / head.size
            status("Buffering $done%  -  peers: ${st.numPeers()}  -  ${st.downloadRate() / 1024} KB/s")
            if (System.currentTimeMillis() - t0 > 180_000) throw TorrentException("Download too slow (timed out). Try another source.")
            delay(500)
        }
        "http://127.0.0.1:${ss.localPort}/video"
    }

    fun stats(): String {
        val h = handle ?: return ""
        return runCatching {
            val st = h.status()
            "Peers: ${st.numPeers()}  •  ${st.downloadRate() / 1024} KB/s  •  ${(st.progress() * 100).toInt()}%"
        }.getOrDefault("")
    }

    fun stop() {
        generation++
        runCatching { server?.close() }
        server = null
        val h = handle
        handle = null
        if (h != null) runCatching { session?.remove(h) }
        saveDir?.let { d -> Thread { runCatching { Thread.sleep(500); d.deleteRecursively() } }.start() }
        saveDir = null
    }

    private fun serve(
        sock: Socket, file: File, size: Long, absOffset: Long, pieceLen: Int, numPieces: Int,
        h: TorrentHandle, mime: String, gen: Int
    ) {
        sock.use {
            val reader = sock.getInputStream().bufferedReader(Charsets.ISO_8859_1)
            val requestLine = reader.readLine() ?: return
            var range: String? = null
            while (true) {
                val line = reader.readLine() ?: break
                if (line.isEmpty()) break
                if (line.startsWith("Range:", ignoreCase = true)) range = line.substring(6).trim()
            }
            var start = 0L
            var end = size - 1
            if (range != null && range.startsWith("bytes=")) {
                val p = range.removePrefix("bytes=").split("-")
                if (p[0].isNotEmpty()) {
                    start = p[0].toLongOrNull() ?: 0L
                    if (p.size > 1 && p[1].isNotEmpty()) end = p[1].toLongOrNull() ?: end
                } else if (p.size > 1 && p[1].isNotEmpty()) {
                    start = (size - (p[1].toLongOrNull() ?: 0L)).coerceAtLeast(0)
                }
            }
            end = minOf(end, size - 1)
            val out = sock.getOutputStream()
            if (start > end || start >= size) {
                out.write("HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */$size\r\nConnection: close\r\n\r\n".toByteArray())
                return
            }
            val len = end - start + 1
            val status = if (range != null) "206 Partial Content" else "200 OK"
            val header = StringBuilder("HTTP/1.1 $status\r\nContent-Type: $mime\r\nAccept-Ranges: bytes\r\nContent-Length: $len\r\n")
            if (range != null) header.append("Content-Range: bytes $start-$end/$size\r\n")
            header.append("Connection: close\r\n\r\n")
            out.write(header.toString().toByteArray())
            if (requestLine.startsWith("HEAD")) { out.flush(); return }

            var raf: RandomAccessFile? = null
            try {
                var pos = start
                val buf = ByteArray(64 * 1024)
                var lastPrioritised = -1
                while (pos <= end && gen == generation) {
                    val piece = ((absOffset + pos) / pieceLen).toInt()
                    if (piece != lastPrioritised) {
                        // keep the next few pieces urgent so playback never starves
                        for (k in 0 until 10) {
                            val p = piece + k
                            if (p < numPieces && !h.havePiece(p)) h.setPieceDeadline(p, 100 + k * 200)
                        }
                        lastPrioritised = piece
                    }
                    var waited = 0
                    while (!h.havePiece(piece)) {
                        if (gen != generation) return
                        Thread.sleep(150)
                        waited += 150
                        if (waited > 120_000) return
                    }
                    if (raf == null) raf = RandomAccessFile(file, "r")
                    val pieceEnd = (piece + 1).toLong() * pieceLen - absOffset // exclusive, relative to file start
                    val n = minOf(buf.size.toLong(), pieceEnd - pos, end - pos + 1).toInt()
                    raf.seek(pos)
                    val read = raf.read(buf, 0, n)
                    if (read <= 0) return
                    out.write(buf, 0, read)
                    pos += read
                }
                out.flush()
            } catch (e: IOException) {
                // player closed the connection (seek or stop): normal
            } finally {
                runCatching { raf?.close() }
            }
        }
    }
}
