// Structured numeric error codes (1000-6099)
export const ERR_CONNECT_FAILED = 1001
export const ERR_DISCONNECTED = 1002
export const ERR_TLS = 1003
export const ERR_RECONNECT_BUF_FULL = 1004
export const ERR_MAX_RECONNECTS = 1005
export const ERR_INVALID_CONFIG = 1006
export const ERR_AUTH_FAILED = 1007
export const ERR_DRAINING_OR_CLOSED = 1008

export const ERR_PROTOCOL_OP = 2001
export const ERR_INVALID_SYNTAX = 2002
export const ERR_MAX_PAYLOAD = 2003
export const ERR_SERVER_ERR = 2004
export const ERR_INVALID_NKEY = 2005

export const ERR_CONNECT_TIMEOUT = 3001
export const ERR_REQUEST_TIMEOUT = 3002
export const ERR_JETSTREAM_TIMEOUT = 3003
export const ERR_ABORTED = 3004

export const ERR_NO_RESPONDERS = 4002
export const ERR_SLOW_CONSUMER = 4005

export const ERR_JETSTREAM_API = 4101
export const ERR_JETSTREAM_NOT_ENABLED = 4103
export const ERR_JETSTREAM_PULL_TERMINAL = 4104

export const ERR_KV_NOT_FOUND = 5001
export const ERR_KV_CAS_MISMATCH = 5002
export const ERR_OBJECT_NOT_FOUND = 5003
export const ERR_OBJECT_INTEGRITY = 5004

export const ERR_SCHEMA_ENCODE = 6001
export const ERR_SCHEMA_INVALID_JSON = 6002
export const ERR_SCHEMA_DECODE = 6003

export class NatsError extends Error {
  readonly code: number

  constructor(code: number, message: string, options?: ErrorOptions) {
    super(message, options)
    this.name = 'NatsError'
    this.code = code
  }
}

export class NatsConnectionError extends NatsError {
  constructor(code: number, message: string, options?: ErrorOptions) {
    super(code, message, options)
    this.name = 'NatsConnectionError'
  }
}

export class NatsProtocolError extends NatsError {
  readonly fatal: boolean

  constructor(code: number, message: string, fatal = true, options?: ErrorOptions) {
    super(code, message, options)
    this.name = 'NatsProtocolError'
    this.fatal = fatal
  }
}

export class NatsTimeoutError extends NatsError {
  constructor(code: number, message: string, options?: ErrorOptions) {
    super(code, message, options)
    this.name = 'NatsTimeoutError'
  }
}

export class NatsRequestError extends NatsError {
  readonly status: number

  constructor(code: number, status: number, message: string, options?: ErrorOptions) {
    super(code, message, options)
    this.name = 'NatsRequestError'
    this.status = status
  }
}

export class NatsSlowConsumerError extends NatsError {
  readonly dropped: number

  constructor(dropped: number, message: string, options?: ErrorOptions) {
    super(ERR_SLOW_CONSUMER, message, options)
    this.name = 'NatsSlowConsumerError'
    this.dropped = dropped
  }
}

export class NatsJetStreamError extends NatsError {
  readonly status: number
  readonly errCode: number

  constructor(
    code: number,
    status: number,
    errCode: number,
    message: string,
    options?: ErrorOptions,
  ) {
    super(code, message, options)
    this.name = 'NatsJetStreamError'
    this.status = status
    this.errCode = errCode
  }
}

export class NatsKvError extends NatsError {
  constructor(code: number, message: string, options?: ErrorOptions) {
    super(code, message, options)
    this.name = 'NatsKvError'
  }
}

export class NatsObjectError extends NatsError {
  constructor(code: number, message: string, options?: ErrorOptions) {
    super(code, message, options)
    this.name = 'NatsObjectError'
  }
}

export class NatsObjectIntegrityError extends NatsObjectError {
  readonly expected: string
  readonly actual: string

  constructor(expected: string, actual: string, message?: string, options?: ErrorOptions) {
    super(
      ERR_OBJECT_INTEGRITY,
      message ?? `Object SHA-256 digest mismatch: expected ${expected}, got ${actual}`,
      options,
    )
    this.name = 'NatsObjectIntegrityError'
    this.expected = expected
    this.actual = actual
  }
}

export class NatsSchemaError extends NatsError {
  constructor(code: number, message: string, options?: ErrorOptions) {
    super(code, message, options)
    this.name = 'NatsSchemaError'
  }
}
