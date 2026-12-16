package cash.z.ecc.android.sdk.internal.storage.block

import android.util.Log
import androidx.annotation.VisibleForTesting
import cash.z.ecc.android.sdk.internal.Twig
import cash.z.ecc.android.sdk.internal.TypesafeBackend
import cash.z.ecc.android.sdk.internal.ext.existsSuspend
import cash.z.ecc.android.sdk.internal.ext.mkdirsSuspend
import cash.z.ecc.android.sdk.internal.ext.toHexReversed
import cash.z.ecc.android.sdk.internal.model.JniBlockMeta
import cash.z.ecc.android.sdk.internal.repository.CompactBlockRepository
import cash.z.ecc.android.sdk.model.BlockHeight
import co.electriccoin.lightwallet.client.model.CompactBlockUnsafe
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.withContext
import java.io.File

internal class FileCompactBlockRepository(
    private val blocksDirectory: File,
    private val backend: TypesafeBackend
) : CompactBlockRepository {
    override suspend fun getLatestHeight() = backend.getLatestCacheHeight()

    override suspend fun findCompactBlock(height: BlockHeight) = backend.findBlockMetadata(height)

    /**
     * Writes each block file in place (truncate, write, close): no temporary file, no rename, no exists check and no
     * delete before the write. All file I/O of the call runs in one [Dispatchers.IO] context.
     *
     * Fund-safety rule: the Rust scanner reads only blocks that have a metadata row, and the rows of this call are
     * saved only after every file of the call is completely written. A file that is short (a write that failed or a
     * process killed during the write) has no row from this call; the next write of that block truncates it. A failed
     * write also removes its own partial file before the error propagates.
     *
     * The rows go to the backend in calls of at most [METADATA_ROWS_PER_CALL] rows: the JNI side keeps a local
     * reference per row until the call returns, and Android before 8.0 aborts the process above 512 of them. A failed
     * metadata save (also a cancellation) fails this write, so the caller's download retry runs and nothing of this
     * call is scanned.
     */
    override suspend fun write(blocks: Flow<CompactBlockUnsafe>): List<JniBlockMeta> =
        withContext(Dispatchers.IO) {
            val written = mutableListOf<JniBlockMeta>()
            blocks.collect { block ->
                writeBlockFile(blocksDirectory, block)
                written.add(block.toJniMetaData())
            }

            if (written.isNotEmpty()) {
                writeMetadata(written)
            }

            written
        }

    /*
     * Write the block metadata rows of one write call, after all its files are written, in calls of at most
     * [METADATA_ROWS_PER_CALL] rows. Any failure propagates.
     */
    private suspend fun writeMetadata(metadata: List<JniBlockMeta>) {
        try {
            metadata.chunked(METADATA_ROWS_PER_CALL).forEach { rows ->
                backend.writeBlockMetadata(rows)
            }
        } catch (t: Throwable) {
            Twig.error { "Failed to write block metadata with $t" }
            throw t
        }
    }

    override suspend fun rewindTo(height: BlockHeight) = backend.rewindBlockMetadataToHeight(height)

    /**
     * Deletes every entry of the blocks directory. Lists names only (no sort, no per-file stat before the delete).
     *
     * @return true when the directory is empty afterwards or does not exist; false when the directory cannot be
     * listed or an entry cannot be deleted.
     */
    override suspend fun deleteAllCompactBlockFiles(): Boolean =
        withContext(Dispatchers.IO) {
            Twig.verbose { "Deleting all blocks from directory ${blocksDirectory.path}" }
            deleteAllEntries(blocksDirectory)
        }

    override suspend fun deleteCompactBlockFiles(blocks: List<JniBlockMeta>): Boolean =
        withContext(Dispatchers.IO) {
            Twig.verbose { "Deleting ${blocks.size} blocks from directory ${blocksDirectory.path}" }

            if (!blocksDirectory.exists()) {
                return@withContext true
            }
            // A file that does not exist counts as deleted, as before; the exists check runs only when delete fails.
            blocks.all { block ->
                val blockFile = block.getFile(blocksDirectory)
                blockFile.delete() || !blockFile.exists()
            }
        }

    companion object {
        /**
         * The name of the directory for downloading blocks
         */
        const val BLOCKS_DOWNLOAD_DIRECTORY = "blocks"

        /**
         * The suffix for block file name
         */
        const val BLOCK_FILENAME_SUFFIX = "-compactblock"

        /**
         * Logcat tag of the Valu block cache line written at start.
         */
        const val LOG_TAG = "VerusBlockCache"

        /**
         * Most metadata rows per backend call (JNI local references; see [write]).
         */
        internal const val METADATA_ROWS_PER_CALL = 100

        /**
         * @param blockCacheRoot The root directory for the compact block cache (contains the database and a
         * subdirectory for the blocks).
         */
        suspend fun new(
            blockCacheRoot: File,
            backend: TypesafeBackend
        ): FileCompactBlockRepository {
            // create and check cache directories
            val blocksDirectory =
                File(blockCacheRoot, BLOCKS_DOWNLOAD_DIRECTORY).also {
                    it.mkdirsSuspend()
                }
            if (!blocksDirectory.existsSuspend()) {
                error("${blocksDirectory.path} directory does not exist and could not be created.")
            }

            clearAtStart(blockCacheRoot, blocksDirectory)

            backend.initBlockMetaDb()

            return FileCompactBlockRepository(blocksDirectory, backend)
        }

        /**
         * Metadata database files at the cache root, as the Rust `FsBlockDb` names them, journal files first.
         */
        internal val BLOCK_META_DB_FILES =
            listOf("blockmeta.sqlite-journal", "blockmeta.sqlite-wal", "blockmeta.sqlite-shm", "blockmeta.sqlite")

        /**
         * Runs in [new] (once per `Synchronizer.new`, so before the first sync of each process), before the metadata
         * database is opened: deletes the metadata database (all rows) and then every block file; [new] then creates
         * an empty metadata database. So no file written by an earlier process (possibly short after a power loss, or
         * written by an older SDK) is ever read, and every row the scanner can see was written in this process after
         * its file was complete. The wallet database keeps the scan progress, so the sync continues from the wallet's
         * saved height. Deleting the file instead of its rows is instant even when an older SDK left millions of rows
         * (it never removed rows after a scan).
         *
         * @throws IllegalStateException when anything cannot be deleted; `Synchronizer.new` then fails.
         */
        private suspend fun clearAtStart(
            blockCacheRoot: File,
            blocksDirectory: File
        ) = withContext(Dispatchers.IO) {
            BLOCK_META_DB_FILES.forEach { name ->
                val file = File(blockCacheRoot, name)
                check(file.delete() || !file.exists()) {
                    "The block metadata file ${file.path} could not be deleted."
                }
            }
            val entries = blocksDirectory.list()?.size
            check(deleteAllEntries(blocksDirectory)) {
                "The block cache in ${blocksDirectory.path} could not be cleared."
            }
            // android.util.Log, not Twig: the consumer ProGuard rules strip Twig info lines from release apps, and QA
            // checks this line. Logs a count only.
            runCatching {
                Log.i(LOG_TAG, "block cache cleared at start: ${entries ?: 0} entries removed, metadata database reset")
            }
        }
    }
}

//
// Private helper functions
//

private fun CompactBlockUnsafe.toJniMetaData(): JniBlockMeta {
    return JniBlockMeta.new(this)
}

private fun JniBlockMeta.createFilename(): String {
    val hashHex = hash.toHexReversed()
    return "$height-$hashHex${FileCompactBlockRepository.BLOCK_FILENAME_SUFFIX}"
}

@VisibleForTesting(otherwise = VisibleForTesting.PRIVATE)
private fun JniBlockMeta.getFile(blocksDirectory: File): File {
    return File(blocksDirectory, createFilename())
}

private fun CompactBlockUnsafe.createFilename(): String {
    val hashHex = hash.toHexReversed()
    return "$height-$hashHex${FileCompactBlockRepository.BLOCK_FILENAME_SUFFIX}"
}

/**
 * Writes the block file in place: `FileOutputStream` creates it or truncates an existing (possibly short) one. On any
 * failure the partial file is deleted (best effort) and the error propagates. Call from an I/O context.
 */
@VisibleForTesting(otherwise = VisibleForTesting.PRIVATE)
internal fun writeBlockFile(
    blocksDirectory: File,
    block: CompactBlockUnsafe
): File {
    val file = File(blocksDirectory, block.createFilename())
    try {
        file.writeBytes(block.compactBlockBytes)
    } catch (t: Throwable) {
        file.delete()
        throw t
    }
    return file
}

/**
 * Deletes every entry of [directory] by name: a file with one delete, a directory recursively.
 *
 * @return true when nothing is left or the directory does not exist; false when it cannot be listed or an entry
 * cannot be deleted. Call from an I/O context.
 */
@VisibleForTesting(otherwise = VisibleForTesting.PRIVATE)
internal fun deleteAllEntries(directory: File): Boolean {
    if (!directory.exists()) {
        return true
    }
    val names = directory.list() ?: return false
    return names.all { name ->
        val entry = File(directory, name)
        entry.delete() || entry.deleteRecursively() || !entry.exists()
    }
}
