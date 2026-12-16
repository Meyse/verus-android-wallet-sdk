package cash.z.ecc.android.sdk.block.processor

import cash.z.ecc.android.sdk.block.processor.model.SyncingResult
import cash.z.ecc.android.sdk.internal.Backend
import cash.z.ecc.android.sdk.internal.TypesafeBackendImpl
import cash.z.ecc.android.sdk.internal.block.CompactBlockDownloader
import cash.z.ecc.android.sdk.internal.model.BlockBatch
import cash.z.ecc.android.sdk.internal.model.JniBlockMeta
import cash.z.ecc.android.sdk.internal.storage.block.FileCompactBlockRepository
import cash.z.ecc.android.sdk.model.BlockHeight
import co.electriccoin.lightwallet.client.LightWalletClient
import co.electriccoin.lightwallet.client.model.BlockHeightUnsafe
import co.electriccoin.lightwallet.client.model.CompactBlockUnsafe
import co.electriccoin.lightwallet.client.model.Response
import co.electriccoin.lightwallet.client.model.TreeStateUnsafe
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.runBlocking
import java.io.File
import java.lang.reflect.Proxy
import java.nio.file.Files
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue

/**
 * Valu: the download stage of one batch ([CompactBlockProcessor.downloadBatchOfBlocks]) with a real file cache, a
 * recording [Backend] and a scripted [LightWalletClient] (no native library, no network).
 */
class CompactBlockProcessorDownloadTest {
    private lateinit var root: File
    private lateinit var blocksDir: File

    private val requestedRanges = mutableListOf<LongRange>()
    private val savedRows = mutableListOf<List<JniBlockMeta>>()
    private var saveFailure: Throwable? = null

    /** Answers one block-range request: the blocks to emit, then an optional failure. */
    private var serve: (LongRange) -> Pair<LongRange, Response.Failure<CompactBlockUnsafe>?> = { it to null }

    @BeforeTest
    fun setUp() {
        root = Files.createTempDirectory("download-test").toFile()
        blocksDir = File(root, FileCompactBlockRepository.BLOCKS_DOWNLOAD_DIRECTORY).apply { mkdirs() }
    }

    @AfterTest
    fun tearDown() {
        root.deleteRecursively()
    }

    private fun block(height: Long) =
        CompactBlockUnsafe(
            height = height,
            hash = ByteArray(32) { (height * 3 + it).toByte() },
            time = 0,
            saplingOutputsCount = 1u,
            orchardOutputsCount = 0u,
            compactBlockBytes = ByteArray(64) { (height + it).toByte() }
        )

    private fun backend(): Backend =
        Proxy.newProxyInstance(Backend::class.java.classLoader, arrayOf(Backend::class.java)) { _, method, args ->
            when (method.name) {
                "getNetworkId" -> 0
                "writeBlockMetadata" -> {
                    @Suppress("UNCHECKED_CAST")
                    savedRows.add((args!![0] as List<JniBlockMeta>).toList())
                    saveFailure?.let { throw it }
                    Unit
                }
                else -> error("unexpected backend call ${method.name}")
            }
        } as Backend

    private fun client(): LightWalletClient =
        Proxy.newProxyInstance(
            LightWalletClient::class.java.classLoader,
            arrayOf(LightWalletClient::class.java)
        ) { _, method, args ->
            when (method.name) {
                // suspend: the proxy returns the value without suspending.
                "getTreeState" -> Response.Success(TreeStateUnsafe(ByteArray(0)))
                "getBlockRange" -> {
                    @Suppress("UNCHECKED_CAST")
                    val range = args!![0] as ClosedRange<BlockHeightUnsafe>
                    val heights = range.start.value..range.endInclusive.value
                    requestedRanges.add(heights)
                    val (served, failure) = serve(heights)
                    val stream: Flow<Response<CompactBlockUnsafe>> =
                        flow {
                            served.forEach { emit(Response.Success(block(it))) }
                            failure?.let { emit(it) }
                        }
                    stream
                }
                else -> error("unexpected client call ${method.name}")
            }
        } as LightWalletClient

    private fun downloader() =
        CompactBlockDownloader(client(), FileCompactBlockRepository(blocksDir, TypesafeBackendImpl(backend())))

    private fun batch(
        start: Long,
        end: Long
    ) = BlockBatch(order = 1, range = BlockHeight(start)..BlockHeight(end))

    private fun deadline() = Response.Failure.Server.DeadlineExceeded<CompactBlockUnsafe>(4, "deadline exceeded")

    @Test
    fun aBatchThatHitsTheDeadlineIsDownloadedIn100BlockParts() =
        runBlocking {
            val batch = batch(4_000_000, 4_000_999)
            // The whole range times out after 300 blocks; requests of 100 blocks succeed.
            serve = { heights ->
                if (heights.count() > 100) {
                    heights.first until heights.first + 300 to deadline()
                } else {
                    heights to null
                }
            }

            val result = CompactBlockProcessor.downloadBatchOfBlocks(downloader(), batch)

            val success = assertIs<SyncingResult.DownloadSuccess>(result)
            assertEquals((4_000_000L..4_000_999L).toList(), success.downloadedBlocks.map { it.height })
            assertEquals(
                listOf(4_000_000L..4_000_999L) + (0 until 10).map { 4_000_000L + it * 100..4_000_099L + it * 100 },
                requestedRanges
            )
            // The timed-out request saved no row; each part saved its own rows.
            assertEquals(10, savedRows.size)
            assertTrue(savedRows.all { it.size == 100 })
        }

    @Test
    fun aPartThatFailsIsRetriedWithoutDownloadingTheEarlierPartsAgain() =
        runBlocking {
            val batch = batch(4_000_000, 4_000_249)
            var partFailures = 0
            serve = { heights ->
                when {
                    heights.count() > 100 -> heights.first until heights.first to deadline()
                    heights.first == 4_000_100L && partFailures++ == 0 -> heights.first until heights.first to deadline()
                    else -> heights to null
                }
            }

            val result = CompactBlockProcessor.downloadBatchOfBlocks(downloader(), batch)

            val success = assertIs<SyncingResult.DownloadSuccess>(result)
            assertEquals((4_000_000L..4_000_249L).toList(), success.downloadedBlocks.map { it.height })
            assertEquals(
                listOf(
                    4_000_000L..4_000_249L,
                    4_000_000L..4_000_099L,
                    4_000_100L..4_000_199L,
                    4_000_100L..4_000_199L,
                    4_000_200L..4_000_249L
                ),
                requestedRanges
            )
        }

    @Test
    fun otherFailuresRetryTheWholeBatch() =
        runBlocking {
            val batch = batch(4_000_000, 4_000_999)
            var failures = 0
            serve = { heights ->
                if (failures++ == 0) {
                    heights.first until heights.first to
                        Response.Failure.Server.Unavailable<CompactBlockUnsafe>(14, "unavailable")
                } else {
                    heights to null
                }
            }

            val result = CompactBlockProcessor.downloadBatchOfBlocks(downloader(), batch)

            assertIs<SyncingResult.DownloadSuccess>(result)
            assertEquals(listOf(4_000_000L..4_000_999L, 4_000_000L..4_000_999L), requestedRanges)
            // The full batch reached the backend in calls of at most 100 rows.
            assertEquals(10, savedRows.size)
        }

    @Test
    fun aFailedMetadataSaveFailsTheDownloadSoTheBatchIsNotScanned() =
        runBlocking {
            val batch = batch(4_000_000, 4_000_049)
            saveFailure = IllegalStateException("disk full")

            val result = CompactBlockProcessor.downloadBatchOfBlocks(downloader(), batch)

            // DownloadFailed: the pipeline propagates it and never runs the scan stage for this batch.
            assertIs<SyncingResult.DownloadFailed>(result)
            // Every attempt downloaded again and tried to save again.
            assertEquals(CompactBlockProcessor.RETRIES, requestedRanges.size)
            assertEquals(CompactBlockProcessor.RETRIES, savedRows.size)
        }
}
