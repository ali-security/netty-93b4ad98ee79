/*
 * Copyright 2026 The Netty Project
 *
 * The Netty Project licenses this file to you under the Apache License,
 * version 2.0 (the "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */
package io.netty.handler.codec.http;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.compression.DecompressionException;
import io.netty.util.ReferenceCountUtil;

/**
 * Enforces a cumulative ceiling on the total number of decompressed bytes a
 * content decoder may emit for a single HTTP message.
 * <p>
 * {@link HttpContentDecompressor} can be configured with a {@code maxAllocation}
 * that bounds how far a compressed body may expand. The decoders it uses do not
 * all enforce such a bound natively: the {@code br} (Brotli), {@code snappy} and
 * {@code zstd} decoders stream their output with no total-size limit, so a small
 * compressed body can expand without bound (a "decompression bomb") even though a
 * limit was configured. This is the weakness described by CVE-2026-42587.
 * <p>
 * This handler is appended to the decompression {@link io.netty.channel.embedded.EmbeddedChannel}
 * immediately after the decoder. It sums the readable bytes of every decompressed
 * buffer and, once the running total exceeds {@code maxAllocation}, throws a
 * {@link DecompressionException}, the same reject-on-overflow behavior that
 * {@link io.netty.handler.codec.compression.ZlibDecoder} already applies to
 * {@code gzip} and {@code deflate}. It is therefore only needed for the encodings
 * whose decoder can not enforce the limit itself, so that the limit can not be
 * bypassed by simply picking a different {@code Content-Encoding}.
 * <p>
 * A {@code maxAllocation} of {@code 0} means "no limit", matching the existing
 * {@link HttpContentDecompressor} contract, so the guard is a no-op unless a
 * limit was explicitly configured.
 */
final class HttpDecompressionAllocationGuard extends ChannelInboundHandlerAdapter {

    private final int maxAllocation;
    private long decompressedBytes;
    private boolean exceeded;

    HttpDecompressionAllocationGuard(int maxAllocation) {
        this.maxAllocation = maxAllocation;
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        if (maxAllocation > 0 && msg instanceof ByteBuf) {
            if (exceeded) {
                // The failure was already reported for this message. A decoder keeps draining its
                // output after the exception is routed to exceptionCaught, so throwing again would
                // log one stack trace per remaining chunk and amplify the very attack being blocked.
                ReferenceCountUtil.release(msg);
                return;
            }
            decompressedBytes += ((ByteBuf) msg).readableBytes();
            if (decompressedBytes > maxAllocation) {
                exceeded = true;
                ReferenceCountUtil.release(msg);
                throw new DecompressionException(
                        "Decompression buffer has exceeded maximum size: " + maxAllocation + " bytes");
            }
        }
        ctx.fireChannelRead(msg);
    }
}
