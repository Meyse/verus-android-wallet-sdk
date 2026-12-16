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
     * saved once, after every file of the call is completely written. A file that is short (a write that failed or a
     * process killed during the write) has no row from this call; the next write of that block truncates it. A failed
     * write also removes its own partial file before the error propagates.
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
     * Write the block metadata rows of one write call, after all its files are written.
     */
    private suspend fun writeMetadata(metadata: List<JniBlockMeta>) {
        runCatching {
            backend.writeBlockMetadata(metadata)
        }.onFailure {
            Twig.error { "Failed to write block metadata with $it" }
            // We should inform the caller about the operation failure as well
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

    /**
     * Run once for each new repository, before the processor can read anything: every synchronizer of this process
     * (and so the first sync of each process) starts from an empty cache. All metadata rows go first, then all files.
     * So no file written by an earlier process (possibly short after a power loss, or written by an older SDK) is
     * ever read, and every row the scanner can see was written in this process after its file was complete. The
     * wallet database keeps the scan progress, so the sync continues from the wallet's saved height.
     *
     * @throws IllegalStateException when the cache cannot be cleared; `Synchronizer.new` then fails.
     */
    private suspend fun clearAtStart(blockCacheRoot: File) {
        backend.rewindBlockMetadataToHeight(BlockHeight(0))
        val entries = withContext(Dispatchers.IO) { blocksDirectory.list()?.size }
        check(deleteAllCompactBlockFiles()) {
            "The block cache in ${blockCacheRoot.path} could not be cleared."
        }
        // android.util.Log, not Twig: the consumer ProGuard rules strip Twig info lines from release apps, and QA
        // checks this line. Logs a count and a folder name only.
        runCatching {
            Log.i(LOG_TAG, "block cache cleared at start: ${entries ?: 0} entries removed, rows cleared")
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

            backend.initBlockMetaDb()

            val repository = FileCompactBlockRepository(blocksDirectory, backend)
            repository.clearAtStart(blockCacheRoot)
            return repository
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
