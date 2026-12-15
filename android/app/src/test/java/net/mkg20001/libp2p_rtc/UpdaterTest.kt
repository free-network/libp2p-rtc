package net.mkg20001.libp2p_rtc

import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

class UpdaterTest {
    private val sums = """
        ab12  rtc-node-linux-x86_64
        CD34 *rtc-node-android-aarch64.so.gz
        ef56  rtc-node-android-x86_64.so.gz
    """.trimIndent()

    @Test
    fun findsTheAssetsSum() {
        assertEquals("cd34", expectedSum(sums, "rtc-node-android-aarch64.so.gz"))
        assertEquals("ef56", expectedSum(sums, "rtc-node-android-x86_64.so.gz"))
        assertNull(expectedSum(sums, "rtc-node-android-aarch64"))
    }
}
