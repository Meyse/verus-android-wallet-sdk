package cash.z.ecc.android.sdk.internal.storage.block

import cash.z.ecc.android.sdk.internal.Backend
import cash.z.ecc.android.sdk.internal.TypesafeBackendImpl
import cash.z.ecc.android.sdk.internal.ext.toHexReversed
import cash.z.ecc.android.sdk.internal.model.JniBlockMeta
import co.electriccoin.lightwallet.client.model.CompactBlockUnsafe
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.runBlocking
import java.io.File
import java.lang.reflect.Proxy
import java.nio.file.Files
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * Valu block cache: in-place writes, one metadata save per write call after all files, clear paths, wipe at start.
 * JVM tests with a recording [Backend] (no native library).
 */
class FileCompactBlockRepositoryCacheTest {
    private lateinit var root: File
    private lateinit var blocksDir: File

    /** Every backend call in order, and for each metadata save whether all its files were complete at that moment. */
    private val calls = mutableListOf<String>()
    private val savedRows = mutableListOf<List<JniBlockMeta>>()
    private val filesCompleteAtSave = mutableListOf<Boolean>()
    private val filesOnDiskAtSave = mutableListOf<Int>()
    private val expectedBytes = mutableMapOf<Long, ByteArray>()

    @BeforeTest
    fun setUp() {
        root = Files.createTempDirectory("block-cache-test").toFile()
        blocksDir = File(root, FileCompactBlockRepository.BLOCKS_DOWNLOAD_DIRECTORY).apply { mkdirs() }
    }

    @AfterTest
    fun tearDown() {
        blocksDir.setWritable(true)
        root.deleteRecursively()
    }

    /** When set, every metadata save throws it (after recording the call). */
    private var saveFailure: Throwable? = null

    private fun recordingBackend(): Backend =
        Proxy.newProxyInstance(Backend::class.java.classLoader, arrayOf(Backend::class.java)) { _, method, args ->
            calls.add(method.name)
            when (method.name) {
                "getNetworkId" -> 0
                "initBlockMetaDb" -> 0
                "writeBlockMetadata" -> {
                    @Suppress("UNCHECKED_CAST")
                    val rows = args!![0] as List<JniBlockMeta>
                    savedRows.add(rows.toList())
                    filesOnDiskAtSave.add(blocksDir.list()!!.size)
                    filesCompleteAtSave.add(
                        rows.all { row ->
                            val file = File(blocksDir, "${row.height}-${row.hash.toHexReversed()}-compactblock")
                            file.isFile && file.readBytes().contentEquals(expectedBytes.getValue(row.height))
                        }
                    )
                    saveFailure?.let { throw it }
                    Unit
                }
                else -> error("unexpected backend call ${method.name}")
            }
        } as Backend

    private fun repository() = FileCompactBlockRepository(blocksDir, TypesafeBackendImpl(recordingBackend()))

    private fun block(
        height: Long,
        size: Int = 300
    ): CompactBlockUnsafe {
        val bytes = ByteArray(size) { (height + it).toByte() }
        expectedBytes[height] = bytes
        return CompactBlockUnsafe(
            height = height,
            hash = ByteArray(32) { (height * 7 + it).toByte() },
            time = 0,
            saplingOutputsCount = 1u,
            orchardOutputsCount = 0u,
            compactBlockBytes = bytes
        )
    }

    private fun fileOf(block: CompactBlockUnsafe) =
        File(blocksDir, "${block.height}-${block.hash.toHexReversed()}-compactblock")

    @Test
    fun rowsAreSavedOnceAfterEveryFileOfTheCallIsComplete() =
        runBlocking {
            val blocks = (1_000_000L until 1_000_080L).map { block(it) }

            val written = repository().write(blocks.asFlow())

            assertEquals(blocks.map { it.height }, written.map { it.height })
            assertEquals(listOf("writeBlockMetadata"), calls)
            assertEquals(blocks.map { it.height }, savedRows.single().map { it.height })
            assertEquals(listOf(true), filesCompleteAtSave)
            // In place: block files only, no temporary file left.
            assertEquals(blocks.map { fileOf(it).name }.toSet(), blocksDir.list()!!.toSet())
        }

    @Test
    fun noRowIsSavedWhenTheStreamFails() =
        runBlocking {
            val blocks = (2_000_000L until 2_000_005L).map { block(it) }
            val failing: Flow<CompactBlockUnsafe> =
                flow {
                    blocks.forEach { emit(it) }
                    throw IllegalStateException("stream broke")
                }

            assertFailsWith<IllegalStateException> { repository().write(failing) }

            // Files without rows are never read by the scanner; the retry overwrites them.
            assertTrue(savedRows.isEmpty())
            assertTrue(calls.isEmpty())
        }

    @Test
    fun aFullBatchIsSavedInCallsOfAtMost100RowsAfterAllItsFiles() =
        runBlocking {
            // A 1000-block batch: on Android 7 one JNI call with 1000 rows overflows the local reference table.
            val blocks = (1_100_000L until 1_101_000L).map { block(it) }

            val written = repository().write(blocks.asFlow())

            assertEquals(1_000, written.size)
            assertEquals(10, savedRows.size)
            assertTrue(savedRows.all { it.size <= FileCompactBlockRepository.METADATA_ROWS_PER_CALL })
            assertEquals(blocks.map { it.height }, savedRows.flatten().map { it.height })
            assertTrue(filesCompleteAtSave.all { it })
            // Every save, the first one too, runs after every file of the batch is written.
            assertEquals(List(10) { 1_000 }, filesOnDiskAtSave)
        }

    @Test
    fun aFailedMetadataSaveFailsTheWrite() =
        runBlocking {
            val blocks = (1_200_000L until 1_200_250L).map { block(it) }
            saveFailure = IllegalStateException("database is locked")

            // The caller (download retry) sees the failure; nothing is returned for scanning.
            val error = assertFailsWith<IllegalStateException> { repository().write(blocks.asFlow()) }
            assertEquals("database is locked", error.message)
            // It stops at the first failed call.
            assertEquals(listOf("writeBlockMetadata"), calls)
        }

    @Test
    fun aCancelledMetadataSavePropagatesTheCancellation() =
        runBlocking {
            val blocks = (1_300_000L until 1_300_010L).map { block(it) }
            saveFailure = kotlinx.coroutines.CancellationException("stopped")

            assertFailsWith<kotlinx.coroutines.CancellationException> { repository().write(blocks.asFlow()) }
            assertEquals(listOf("writeBlockMetadata"), calls)
        }

    @Test
    fun shortFileWithoutRowIsOverwritten() =
        runBlocking {
            val block = block(3_000_000L, size = 500)
            // A process killed during an in-place write leaves a short file (and no row).
            fileOf(block).writeBytes(byteArrayOf(1, 2, 3))
            // A longer stale file is truncated as well.
            val other = block(3_000_001L, size = 10)
            fileOf(other).writeBytes(ByteArray(4_000) { 9 })

            repository().write(listOf(block, other).asFlow())

            assertContentEquals(expectedBytes.getValue(block.height), fileOf(block).readBytes())
            assertContentEquals(expectedBytes.getValue(other.height), fileOf(other).readBytes())
            assertEquals(listOf(true), filesCompleteAtSave)
        }

    @Test
    fun failedFileWriteLeavesNoFileAndNoRow() =
        runBlocking {
            val good = block(4_000_000L)
            val bad = block(4_000_001L)
            // A directory in place of the file makes the write fail.
            fileOf(bad).mkdirs()

            assertFailsWith<java.io.IOException> { repository().write(listOf(good, bad).asFlow()) }

            assertFalse(fileOf(bad).exists())
            assertTrue(savedRows.isEmpty())
        }

    @Test
    fun deleteCompactBlockFilesRemovesOnlyTheGivenBlocks() =
        runBlocking {
            val repository = repository()
            val blocks = (5_000_000L until 5_000_010L).map { block(it) }
            val written = repository.write(blocks.asFlow())
            val keep = block(5_000_010L)
            repository.write(listOf(keep).asFlow())

            // The first four of the batch were already removed by someone else: still a success.
            written.take(4).forEach { meta ->
                File(blocksDir, "${meta.height}-${meta.hash.toHexReversed()}-compactblock").delete()
            }
            assertTrue(repository.deleteCompactBlockFiles(written))

            assertEquals(setOf(fileOf(keep).name), blocksDir.list()!!.toSet())
        }

    @Test
    fun deleteAllCompactBlockFilesRemovesEverythingInTheBlocksDirectory() =
        runBlocking {
            val repository = repository()
            repository.write((6_000_000L until 6_000_020L).map { block(it) }.asFlow())
            // Left by the old SDK: a temporary file and a nested directory.
            File(blocksDir, "6000020-00ff-compactblock.tmp").writeBytes(byteArrayOf(1))
            File(blocksDir, "nested").apply { mkdirs() }.resolve("x").writeBytes(byteArrayOf(2))

            assertTrue(repository.deleteAllCompactBlockFiles())

            assertTrue(blocksDir.isDirectory)
            assertEquals(0, blocksDir.list()!!.size)
            // Nothing to delete is a success too.
            assertTrue(repository.deleteAllCompactBlockFiles())
        }

    @Test
    fun deleteAllEntriesFailsWhenTheDirectoryCannotBeListedOrEmptied() {
        val notADirectory = File(root, "file").apply { writeBytes(byteArrayOf(1)) }
        assertFalse(deleteAllEntries(notADirectory))
        assertTrue(deleteAllEntries(File(root, "missing")))

        File(blocksDir, "1-00-compactblock").writeBytes(byteArrayOf(1))
        blocksDir.setWritable(false)
        if (!File(blocksDir, "probe").let { runCatching { it.createNewFile() }.getOrDefault(false) }) {
            // Only meaningful when the test does not run as root.
            assertFalse(deleteAllEntries(blocksDir))
        }
    }

    @Test
    fun newRepositoryClearsMetadataAndFilesBeforeTheMetadataDbIsOpened() =
        runBlocking {
            // Files from an earlier process (one of them short), a leftover temporary file, and the metadata
            // database with a journal (rows that pointed at those files).
            File(blocksDir, "7000000-aa-compactblock").writeBytes(ByteArray(300))
            File(blocksDir, "7000001-bb-compactblock").writeBytes(ByteArray(3))
            File(blocksDir, "7000002-cc-compactblock.tmp").writeBytes(ByteArray(3))
            File(root, "blockmeta.sqlite").writeBytes(ByteArray(4096))
            File(root, "blockmeta.sqlite-journal").writeBytes(ByteArray(512))
            val walletDbNeighbour = File(root, "other.sqlite").apply { writeBytes(ByteArray(10)) }

            val backend =
                Proxy.newProxyInstance(Backend::class.java.classLoader, arrayOf(Backend::class.java)) { _, method, _ ->
                    calls.add(method.name)
                    // When the metadata database is opened, everything old is already gone.
                    assertEquals("initBlockMetaDb", method.name)
                    assertFalse(File(root, "blockmeta.sqlite").exists())
                    assertFalse(File(root, "blockmeta.sqlite-journal").exists())
                    assertEquals(0, blocksDir.list()!!.size)
                    0
                } as Backend

            FileCompactBlockRepository.new(root, TypesafeBackendImpl(backend))

            assertEquals(listOf("initBlockMetaDb"), calls)
            assertEquals(0, blocksDir.list()!!.size)
            // Only the cache's own files are touched.
            assertTrue(walletDbNeighbour.exists())
        }

    @Test
    fun newRepositoryFailsWhenTheCacheCannotBeCleared() =
        runBlocking {
            File(blocksDir, "8000000-aa-compactblock").writeBytes(ByteArray(3))
            blocksDir.setWritable(false)
            val probe = File(blocksDir, "probe")
            if (runCatching { probe.createNewFile() }.getOrDefault(false)) {
                probe.delete()
                return@runBlocking // running as root: permissions do not apply
            }

            assertFailsWith<IllegalStateException> {
                FileCompactBlockRepository.new(root, TypesafeBackendImpl(recordingBackend()))
            }
        }
}
