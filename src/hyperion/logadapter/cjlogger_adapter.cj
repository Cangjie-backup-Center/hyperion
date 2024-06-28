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

package hyperion.logadapter

from std import log.Logger as CJLogger
from std import log.LogLevel as CJLogLevel
from std import log.SimpleLogger as CJSimpleLogger

/**
 * 将Logger委托给仓颉log.SimpleLogger的LoggerFactory
 */
public class CJLoggerFactory <: ILoggerFactory {
    public func getInstance(name: String): Logger {
        if (let Some(outputStream) <- LoggerFactory.getOutputStream()) {
            return CJLoggerAdater(name, LoggerFactory.getLevel(), outputStream)
        } else {
            return CJLoggerAdater(name, LoggerFactory.getLevel(), Console.stdOut)
        }
    }
}

public class CJLoggerAdater <: Logger {
    private let delegate: CJSimpleLogger

    public init(name: String, level: LogLevel, outputStream: OutputStream) {
        this.delegate = CJSimpleLogger(name, toCJLoggerLevel(level), outputStream)
    }

    public static func toCJLoggerLevel(logLevel: LogLevel): CJLogLevel {
        match (logLevel) {
            case ALL => CJLogLevel.ALL
            case TRACE => CJLogLevel.TRACE
            case DEBUG => CJLogLevel.DEBUG
            case INFO => CJLogLevel.INFO
            case WARN => CJLogLevel.WARN
            case ERROR => CJLogLevel.ERROR
            case OFF => CJLogLevel.OFF
        }
    }

    public static func toLoggerLevel(cjlogLevel: CJLogLevel): LogLevel {
        match (cjlogLevel) {
            case ALL => LogLevel.ALL
            case TRACE => LogLevel.TRACE
            case DEBUG => LogLevel.DEBUG
            case INFO => LogLevel.INFO
            case WARN => LogLevel.WARN
            case ERROR => LogLevel.ERROR
            case OFF => LogLevel.OFF
        }
    }

    public func isTraceEnabled(): Bool {
        return LogLevel.TRACE >= toLoggerLevel(delegate.level)
    }

    public func isDebugEnabled(): Bool {
        return LogLevel.DEBUG >= toLoggerLevel(delegate.level)
    }

    public func isInfoEnabled(): Bool {
        return LogLevel.INFO >= toLoggerLevel(delegate.level)
    }

    public func isWarnEnabled(): Bool {
        return LogLevel.WARN >= toLoggerLevel(delegate.level)
    }

    public func isErrorEnabled(): Bool {
        return LogLevel.ERROR >= toLoggerLevel(delegate.level)
    }

    public func trace(message: String): Unit {
        delegate.trace(message)
    }

    public func trace(message: String, exception: Exception): Unit {
        let builder = StringBuilder()
        builder.append(message)
        builder.append(DefaultSimpleLogFormatter.LINE_SEPARATOR)
        DefaultSimpleLogFormatter.formatException(builder, exception)
        delegate.trace(builder.toString())
    }

    public func debug(message: String): Unit {
        delegate.debug(message)
    }

    public func debug(message: String, exception: Exception): Unit {
        let builder = StringBuilder()
        builder.append(message)
        builder.append(DefaultSimpleLogFormatter.LINE_SEPARATOR)
        DefaultSimpleLogFormatter.formatException(builder, exception)
        delegate.debug(builder.toString())
    }

    public func info(message: String): Unit {
        delegate.info(message)
    }

    public func info(message: String, exception: Exception): Unit {
        let builder = StringBuilder()
        builder.append(message)
        builder.append(DefaultSimpleLogFormatter.LINE_SEPARATOR)
        DefaultSimpleLogFormatter.formatException(builder, exception)
        delegate.info(builder.toString())
    }

    public func warn(message: String): Unit {
        delegate.warn(message)
    }

    public func warn(message: String, exception: Exception): Unit {
        let builder = StringBuilder()
        builder.append(message)
        builder.append(DefaultSimpleLogFormatter.LINE_SEPARATOR)
        DefaultSimpleLogFormatter.formatException(builder, exception)
        delegate.warn(builder.toString())
    }

    public func error(message: String): Unit {
        delegate.error(message)
    }

    public func error(message: String, exception: Exception): Unit {
        let builder = StringBuilder()
        builder.append(message)
        builder.append(DefaultSimpleLogFormatter.LINE_SEPARATOR)
        DefaultSimpleLogFormatter.formatException(builder, exception)
        delegate.error(builder.toString())
    }

    public func setLevel(level: LogLevel): Unit {
        delegate.level = toCJLoggerLevel(level)
    }

    public func getLevel(): LogLevel {
        return toLoggerLevel(delegate.level)
    }

    public func isLoggable(level: LogLevel): Bool {
        return level >= toLoggerLevel(delegate.level)
    }

    public func log(level: LogLevel, message: String): Unit {
        delegate.log(toCJLoggerLevel(level), message)
    }

    public func log(level: LogLevel, message: String, exception: Exception): Unit {
        let builder = StringBuilder()
        builder.append(message)
        builder.append(DefaultSimpleLogFormatter.LINE_SEPARATOR)
        DefaultSimpleLogFormatter.formatException(builder, exception)
        delegate.log(toCJLoggerLevel(level), builder.toString())
    }

    public func setOutput(outputstream: OutputStream): Unit {
        delegate.setOutput(outputstream)
    }
}
