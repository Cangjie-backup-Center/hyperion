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

from std import collection.ArrayList
from std import collection.LinkedList
from std import collection.concurrent.BlockingQueue

/**
 * 记录IO处理过程中的异常和编解码结果
 *
 */
public class IoFilterContext {
    private var exception: ?Exception = None

    /**
     * 记录IoFilter处理的结果消息，通常一个IoFilter只产生一个结果消息，但是允许IoFilter产生多个结果消息， 例如LengthBasedFrameCodec。
     */
    private var outMessages: LinkedList<Any> = LinkedList<Any>()

    private var readCompletion: ?ReadCompletion = None

    private var writePromise: ?WritePromise = None

    public func exceptionCaught(exception: Exception) {
        this.exception = exception
    }

    public func isExceptionCaughted(): Bool {
        return this.exception.isSome()
    }

    public func getException(): ?Exception {
        return this.exception
    }

    public func clearException(): Unit {
        this.exception = None
    }

    public func setReadCompletion(readCompletion: ReadCompletion): Unit {
        this.readCompletion = readCompletion
    }

    public func getReadCompletion(): ?ReadCompletion {
        return this.readCompletion
    }

    public func setWritePromise(writePromise: WritePromise): Unit {
        this.writePromise = writePromise
    }

    public func getWritePromise(): ?WritePromise {
        return this.writePromise
    }

    public func offerMessage(out: Any) {
        this.outMessages.append(out)
    }

    /**
     * 取走一个消息
     */
    public func takeMessage(): ?Any {
        return outMessages.popFirst()
    }

    /**
     * 取走所有消息
     */
    public func takeAllMessages(): ArrayList<Any> {
        let results = ArrayList<Any>()
        results.appendAll(outMessages)
        outMessages.clear()
        return results
    }

    public func getAllMessages(): ArrayList<Any> {
        let results = ArrayList<Any>()
        results.appendAll(outMessages)
        return results
    }
}

/**
 * 入栈出栈消息加工
 *
 *
 */
public interface IoFilter <: ToString {

    /**
     * 处理入栈消息
     *
     * @throws TransportException
     */
    func inboundMessage(context: IoFilterContext, session: Session, inMessages: ArrayList<Any>): Unit

    /**
     *  处理出栈消息
     *
     * @throws TransportException
     */
    func outboundMessage(context: IoFilterContext, session: Session, outMessages: ArrayList<Any>): Unit
}

/**
 *  只处理单个入栈消息、单个出栈消息的IoFilter
 */
public abstract open class SingularMessageIoFilter <: IoFilter {

    // 是否跳过异常
    private let skipOnException: Bool

    public init() {
        this.skipOnException = true
    }

    public init(skipOnException!: Bool) {
        this.skipOnException = skipOnException
    }

    /**
     * 处理入栈消息
     *
     * @throws TransportException
     */
    public func inboundMessage(context: IoFilterContext, session: Session, inMessages: ArrayList<Any>): Unit {
        if (skipOnException && context.isExceptionCaughted()) {
            return
        }

        if (let Some(ex) <- context.getException()) {
            context.clearException()
            processInboundException(context, session, ex)
            return
        }

        if (inMessages.isEmpty()) {
            let ex = TransportException("Empty inbound messages")
            processInboundException(context, session, ex)
            return
        }

        try {
            checkInboundMessage(context, session, inMessages)
        } catch (ex: Exception) {
            processInboundException(context, session, ex)
            return
        }

        try {
            processInboundMessage(context, session, inMessages[0])
        } catch (ex: Exception) {
            processInboundException(context, session, ex)
        }
    }

    /**
     * 检查入栈消息
     */
    protected open func checkInboundMessage(context: IoFilterContext, session: Session, inMessages: ArrayList<Any>): Unit {
    }

    /**
     * 处理入栈消息
     *
     */
    public open func processInboundMessage(context: IoFilterContext, session: Session, inMessage: Any): Unit

    /**
     * 处理入栈异常
     *
     */
    public open func processInboundException(context: IoFilterContext, session: Session, ex: Exception): Unit

    /**
     *  处理出栈消息
     *
     * @throws TransportException
     */
    public func outboundMessage(context: IoFilterContext, session: Session, outMessages: ArrayList<Any>): Unit {
        if (skipOnException && context.isExceptionCaughted()) {
            return
        }

        if (let Some(ex) <- context.getException()) {
            context.clearException()
            processOutboundException(context, session, ex)
            return
        }

        if (outMessages.isEmpty()) {
            let ex = TransportException("Empty outbound messages")
            processOutboundException(context, session, ex)
            return
        }

        try {
            checkOutboundMessage(context, session, outMessages)
        } catch (ex: Exception) {
            processOutboundException(context, session, ex)
            return
        }

        try {
            processOutboundMessage(context, session, outMessages[0])
        } catch (ex: Exception) {
            processOutboundException(context, session, ex)
        }
    }

    /**
     * 检查出栈消息
     */
    protected open func checkOutboundMessage(context: IoFilterContext, session: Session, outMessages: ArrayList<Any>): Unit {
    }

    /**
     * 处理出栈消息
     *
     */
    public open func processOutboundMessage(context: IoFilterContext, session: Session, outMessage: Any): Unit

    /**
     * 处理出栈异常
     *
     */
    public open func processOutboundException(context: IoFilterContext, session: Session, ex: Exception): Unit
}

public class IoFilterChain <: MessageCompletedHandler {

    /**
     * 消息处理器列表
     */
    private let filters = ArrayList<IoFilter>()

    private var delegate: ?MessageCompletedHandler = None

    private var bufferAllocator: ByteBufferAllocator = ArrayByteBufferAllocator(8192, false)

    public func addFilter(filter: IoFilter) {
        filters.append(filter)
    }

    public func clearFilters() {
        filters.clear()
    }

    public func setBufferAllocator(bufferAllocator: ByteBufferAllocator): Unit {
        this.bufferAllocator = bufferAllocator
    }

    public func getBufferAllocator(): ByteBufferAllocator {
        return this.bufferAllocator
    }

    public func setMessageCompletedHandler(messageCompletedListener: MessageCompletedHandler) {
        this.delegate = messageCompletedListener
    }

    public func messageCompleted(buffer: ByteBuffer, status: MessageCompletedStatus) {
        if (let Some(handler) <- delegate) {
            handler.messageCompleted(buffer, status)
        } else {
            throw TransportException("MessageCompletedHandler is required")
        }
    }

    /**
     * 处理入栈消息
     *
     * @throws TransportException
     */
    public func inbound(context: IoFilterContext, session: Session, message: Any): ArrayList<Any> {
        var inMessages = ArrayList<Any>()
        inMessages.append(message)
        return inbound(context, session, inMessages)
    }

    /**
     * 处理在连接上读原始数据的异常
     *
     * 因入栈消息为异步通知，需要使用专有方法处理
     *
     * @throws TransportException
     */
    public func onConnectionReadException(session: Session, exception: Exception): ArrayList<Any> {
        let context = IoFilterContext()
        context.exceptionCaught(exception)
        return inbound(context, session, ArrayList<Any>())
    }

    private func inbound(context: IoFilterContext, session: Session, messages: ArrayList<Any>) {
        var index = 0
        let size = filters.size

        var inMessages = messages
        while (index < size) {
            let handler = filters.get(index)
            if (let Some(handler) <- handler) {
                try {
                    handler.inboundMessage(context, session, inMessages)
                } catch (ex: Exception) {
                    context.exceptionCaught(ex)
                }

                if (index + 1 < size) {
                    // 存在下一个Filter，将结果传递给下一个Filter处理
                    inMessages = context.takeAllMessages()
                }
            }

            index++
        }

        if (context.isExceptionCaughted()) {
            if (let Some(exception) <- context.getException()) {
                if (let Some(transEx) <- exception as TransportException) {
                    throw transEx
                }

                throw TransportException("Failure to process inbound messages", exception)
            }
        }

        // 返回LinkedList<Any>，避免处理?Any
        return context.getAllMessages()
    }

    /**
     *  处理出栈消息
     *
     * @throws TransportException
     */
    public func outbound(context: IoFilterContext, session: Session, message: Any): ArrayList<ByteBuffer> {
        // 倒序方式处理
        var size = filters.size
        var outMessages = ArrayList<Any>()
        outMessages.append(message)
        while (size > 0) {
            let handler = filters.get(size - 1)
            if (let Some(handler) <- handler) {
                try {
                    handler.outboundMessage(context, session, outMessages)
                } catch (ex: Exception) {
                    context.exceptionCaught(ex)
                }

                if ((size - 1) > 0) {
                    // 存在下一个Filter，将结果传递给下一个Filter处理
                    outMessages = context.takeAllMessages()
                } else {
                    break
                }
            }

            size--
        }

        if (context.isExceptionCaughted()) {
            if (let Some(exception) <- context.getException()) {
                if (let Some(transEx) <- exception as TransportException) {
                    throw transEx
                }

                throw TransportException("Failure to process outbound messages", exception)
            }
        }

        // 调用takeAllMessages方法，而不是takeMessage方法，原因为一些IoFilter(例如LengthBasedFrameCodec)会放多个ByteBuffer消息
        let writeMessages = context.takeAllMessages()
        if (writeMessages.isEmpty()) {
            throw TransportException("Empty outbound messages")
        }

        let results = ArrayList<ByteBuffer>()
        for (writeMessage in writeMessages) {
            if (let Some(buffer) <- writeMessage as ByteBuffer) {
                // 最终消息仅支持ByteBuffer
                results.append(buffer)
            } else {
                if (let Some(toString) <- writeMessage as ToString) {
                    throw TransportException("Only ByteBuffer is accept as final outbound message, ${toString}")
                } else {
                    throw TransportException("Only ByteBuffer is accept as final outbound message")
                }
            }
        }

        return results
    }
}
