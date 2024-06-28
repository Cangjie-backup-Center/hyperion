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

from std import time.{Duration, DurationExtension}
import hyperion.objectpool.ObjectPool
import hyperion.objectpool.GenericObjectPool
import hyperion.objectpool.PoolConfig
import hyperion.threadpool.ThreadPool

public open class ClientEndpointConfig <: TcpSocketOptions {
    // 服务端监听地址
    private var hostVal: String = "127.0.0.1"

    public mut prop host: String {
        get() {
            hostVal
        }
        set(v) {
            this.hostVal = v
        }
    }

    private var minConnectionsVal = 0

    public mut prop minConnections: Int64 {
        get() {
            minConnectionsVal
        }
        set(v) {
            this.minConnectionsVal = v
        }
    }

    private var maxConnectionsVal = 1

    public mut prop maxConnections: Int64 {
        get() {
            maxConnectionsVal
        }
        set(v) {
            this.maxConnectionsVal = v
        }
    }

    private var waitConnectionTimeoutVal: Duration = Duration.second * 30

    public mut prop waitConnectionTimeout: Duration {
        get() {
            return waitConnectionTimeoutVal
        }
        set(value) {
            this.waitConnectionTimeoutVal = value
        }
    }

    public func getPoolConfig(): PoolConfig {
        let poolConfig = PoolConfig()
        poolConfig.minActiveSize = minConnections
        poolConfig.maxActiveSize = maxConnections
        poolConfig.idleTimeout = idleTimeout
        poolConfig.borrowTimeout = waitConnectionTimeout
        return poolConfig
    }
}

public open class ClientTcpEndpoint <: AbstractEndPoint {
    private let connectionConfig: ClientEndpointConfig
    private let connectionPool: ObjectPool<Connection>
    private let socketConnFactory: ClientSocketConnectionFactory

    public init(connectionConfig: ClientEndpointConfig, threadPool: ThreadPool) {
        super(threadPool)
        this.connectionConfig = connectionConfig
        this.socketConnFactory = ClientSocketConnectionFactory(connectionConfig, ioFilterChain, threadPool)
        this.connectionPool = GenericObjectPool<Connection>(
            connectionConfig.getPoolConfig(),
            socketConnFactory
        )
        this.socketConnFactory.setConnectionPool(connectionPool)
    }

    public func setConnectionInitializer(connInitializer: ConnectionInitializer) {
        socketConnFactory.setConnectionInitializer(connInitializer)
    }

    public func createSession(): Session {
        if (isStoped()) {
            throw TransportException("Endpoint stoped")
        }

        try {
            let conn = connectionPool.borrowObject()
            if (conn.isClosed()) {
                throw TransportException("Connection closed")
            }

            return DefaultSession(conn, filterChain)
        } catch (ex: Exception) {
            if (let Some(transportEx) <- ex as TransportException) {
                throw transportEx
            }

            throw TransportException("Failure to create session, error: ${ex.message}", ex)
        }
    }

    public func invalidateConnectionPool() {
        connectionPool.invalidateAll()
    }

    public func start() {
    }

    public func getRemoteAddress(): String {
        return connectionConfig.host + ":" + connectionConfig.port.toString()
    }

    /**
     * 关闭客户端连接池和线程池
     */
    public func stop() {
        super.stop()

        connectionPool.close()
    }
}
