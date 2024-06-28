/**
 * Copyright 2024 Beijing Baolande Software Corporation
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * Runtime Library Exception to the Apache 2.0 License:
 *
 * As an exception, if you use this Software to compile your source code and
 * portions of this Software are embedded into the binary product as a result,
 * you may redistribute such product without providing attribution as would
 * otherwise be required by Sections 4(a), 4(b) and 4(d) of the License.
 */

package hyperion.transport

from std import socket.SocketException
from std import socket.SocketTimeoutException
from std import time.DateTime
import hyperion.logadapter.Logger
import hyperion.logadapter.LoggerFactory
import hyperion.logadapter.LogLevel
import hyperion.buffer.ArrayByteBuffer
import hyperion.buffer.ArrayByteBufferAllocator
import hyperion.buffer.ByteBuffer
import hyperion.buffer.ByteBufferAllocator
import hyperion.buffer.PooledArrayByteBufferAllocator
import hyperion.threadpool.Runnable

/**
 * 事件处理器
 */
public abstract class EventLoopHandler <: Runnable {
    protected static let logger = LoggerFactory.getLogger("transport")

    private let threadPoolVal: ThreadPool

    private let sessionVal: IoSession

    private var attachmentVal: ?ByteBuffer = None

    private let allocator: ArrayByteBufferAllocator = ArrayByteBufferAllocator(8192)

    public init(threadPool: ThreadPool, session: IoSession) {
        this.threadPoolVal = threadPool
        this.sessionVal = session
    }

    public prop threadPool: ThreadPool {
        get() {
            return threadPoolVal
        }
    }

    public prop session: IoSession {
        get() {
            return sessionVal
        }
    }

    public mut prop attachment: ?ByteBuffer {
        get() {
            return attachmentVal
        }
        set(value) {
            this.attachmentVal = value
        }
    }

    public func run() {
        try {
            doEventLoopProcess(session.connection)
        } catch (ex: Exception) {
            logger.log(LogLevel.ERROR, "Failure to process message on connection ${session.connection}", ex)
        }
    }

    /**
     * 读取消息
     */
    private func doEventLoopProcess(connection: Connection) {
        var byteBuffer = getBuffer()
        let status = MessageCompletedStatus()
        var readCount = 0
        var soTimeoutTimes = 0
        var startReadingTime = DateTime.now()
        var readCompletion: ?ReadCompletion = None
        while (readCount != -1) {
            try {
                checkMessageComplete(byteBuffer, status)
                if (status.completed) {
                    /*
                     * 读完报文之后的回调，用于执行需要和读报文的顺序保持一致的操作。
                     * 例如： Redis的响应报文和发送的Redis命令的顺序需要保持一致。
                     */
                    if (let Some(completionHandler) <- connection.getReadCompletionHandler()) {
                        readCompletion = completionHandler.readCompletion()
                    }

                    // 放入线程池，读取和处理下一条消息
                    threadPool.addTask(this)
                    break
                }

                if (let Some(messageSize) <- status.messageSize) {
                    // 已经知道需要读取报文的长度，限制读取报文的长度
                    if (byteBuffer.remainingCapacity() > messageSize - byteBuffer.position()) {
                        byteBuffer.limit(messageSize)
                    } else {
                        byteBuffer.expandAndLimit(messageSize)
                    }

                    // 阻塞读取到需要的数据
                    readCount = connection.readFully(byteBuffer)
                } else {
                    if (!byteBuffer.hasRemaining()) {
                        // 扩展容量
                        byteBuffer = expandBuffer(byteBuffer)
                    }

                    // 尝试读取一些数据
                    readCount = connection.read(byteBuffer)
                }

                // 取消超时时间
                connection.cancelExpireTime()
            } catch (ex: SocketTimeoutException) {
                if (logger.isDebugEnabled()) {
                    logger.log(LogLevel.DEBUG, ex.message, ex)
                }

                if (!(byteBuffer.position() > 0)) {
                    // 未读取到报文，放入线程池排队
                    threadPool.addTask(this)

                    if (connection.isExpired()) {
                        // 连接空闲超时
                        logger.log(LogLevel.WARN, "Close idle timeout Connection ${connection}")
                        connection.close(markInvalid: true)
                        return
                    }

                    connection.setExpireTimeIfAbsent()

                    // 结束当前任务
                    return
                } else {
                    soTimeoutTimes++
                    if (soTimeoutTimes > 3) {
                        logger.log(LogLevel.WARN, "Cloud not read data from ${connection}, close it")
                        connection.close(markInvalid: true)
                        return
                    }

                    // 读取到部分报文，再次尝试读取剩余报文
                    continue
                }
            } catch (ex: Exception) {
                if (!connection.isClosed()) {
                    logger.log(LogLevel.ERROR, "Connection closed: ${connection}", ex)
                    connection.close(markInvalid: true)
                } else {
                    if (logger.isDebugEnabled()) {
                        logger.log(LogLevel.DEBUG, "Connection already closed: ${connection}", ex)
                    }
                }

                onConnectionReadException(ex)
                return
            }
        }

        byteBuffer.flip()

        try {
            if (let Some(readCompletion) <- readCompletion) {
                let results = session.onMessageRead(byteBuffer, readCompletion)
                if (!results.isEmpty()) {
                    processMessage(results)
                }
            } else {
                let results = session.onMessageRead(byteBuffer)
                if (!results.isEmpty()) {
                    processMessage(results)
                }
            }
        } catch (ex: Exception) {
            logger.log(LogLevel.ERROR, "Failure to process inbound message on ${connection}", ex)
        }
    }

    private func getBuffer(): ByteBuffer {
        let byteBuffer: ByteBuffer
        if (let Some(attach) <- attachment) {
            byteBuffer = attach
            attachment = None<ByteBuffer>
        } else {
            byteBuffer = allocator.allocate()
        }

        return byteBuffer
    }

    /**
     * 检查报文是否已经读取完整
     */
    private func checkMessageComplete(byteBuffer: ByteBuffer, status: MessageCompletedStatus) {
        if (byteBuffer.position() == 0) {
            status.completed = false
            return
        }

        session.messageCompleted(byteBuffer, status)

        if (let Some(messageSize) <- status.messageSize) {
            // 处理超出读取的部分
            if (byteBuffer.position() > messageSize + 1) {
                let exceeding = byteBuffer.position() - messageSize
                if (exceeding > 0) {
                    // 将超出部分已经拷贝到attachment中
                    copyToAttachBuffer(exceeding, byteBuffer)
                }

                // 限制读取数据的长度为消息报文的长度, 不需要扩展
                byteBuffer.limit(messageSize)
            }
        }
    }

    /**
     * 将多余部分已经拷贝到attachment中
     */
    private func copyToAttachBuffer(exceeding: Int64, byteBuffer: ByteBuffer): Unit {
        let remaingBuffer = allocator.allocate(exceeding)
        // 切割byteBuffer的position-exceeding..position区间，放入到remaingBuffer中
        remaingBuffer.put(byteBuffer.toArray(index: byteBuffer.position() - exceeding, length: exceeding))
        this.attachment = remaingBuffer
    }

    /**
     * 扩展ByteBuffer
     *
     * @throws TransportException
     */
    private func expandBuffer(byteBuffer: ByteBuffer): ByteBuffer {
        if (byteBuffer.expandSupport) {
            byteBuffer.expand()
            return byteBuffer
        } else {
            throw TransportException("Cloud not expand ByteBuffer ${byteBuffer}")
        }
    }

    /**
     * 扩展ByteBuffer, 并限制limit为messageSize
     *
     * @throws TransportException
     */
    private func expandBuffer(byteBuffer: ByteBuffer, messageSize: Int64): ByteBuffer {
        if (byteBuffer.expandSupport) {
            byteBuffer.expandAndLimit(messageSize)
            return byteBuffer
        } else {
            throw TransportException("Cloud not expand ByteBuffer ${byteBuffer}")
        }
    }

    public func onConnectionReadException(ex: Exception): Unit

    public func processMessage(messages: ArrayList<Any>): Unit
}

/**
 * 只处理入栈消息
 */
public class SimpleInboudEventLoopHandler <: EventLoopHandler {
    public init(threadPool: ThreadPool, session: IoSession) {
        super(threadPool, session)
    }

    public func onConnectionReadException(ex: Exception): Unit {
        session.onConnectionReadException(ex)
    }

    public func processMessage(messages: ArrayList<Any>): Unit {
        // do nothing
    }
}

/**
 * 处理入栈消息，并将处理结果出栈
 */
public open class SimpleInboudOutboundEventLoopHandler <: EventLoopHandler {
    public init(threadPool: ThreadPool, session: IoSession) {
        super(threadPool, session)
    }

    public func onConnectionReadException(ex: Exception): Unit {
        // do nothing
    }

    public func processMessage(messages: ArrayList<Any>): Unit {
        for (message in messages) {
            session.writeMessage(message)
        }

        session.flush()
    }
}
