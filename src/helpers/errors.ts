import HttpStatusCodes from 'http-status-codes';

/**
 * An error already classified to an HTTP status. Throw these (or the subclasses below)
 * from controllers/services/middleware; the central error handler reads `.statusCode` +
 * `.message` straight onto the response.
 *
 * `message` is client-safe and goes in the response body. `detail` is internal-only (upstream
 * errors, IDs, stack context) — it reaches the logs via pino's `err` serializer, never the client.
 */
export class AppError extends Error {
  constructor(
    readonly statusCode: number,
    message: string,
    readonly detail?: string,
  ) {
    super(message);
    this.name = new.target.name;
  }
}

// ponytail: add 403/etc. when a real case appears.
export class NotFoundError extends AppError {
  constructor(message: string, detail?: string) {
    super(HttpStatusCodes.NOT_FOUND, message, detail);
  }
}

export class BadRequestError extends AppError {
  constructor(message: string, detail?: string) {
    super(HttpStatusCodes.BAD_REQUEST, message, detail);
  }
}

export class TooManyRequestsError extends AppError {
  constructor(message: string, detail?: string) {
    super(HttpStatusCodes.TOO_MANY_REQUESTS, message, detail);
  }
}

export class ConflictError extends AppError {
  constructor(message: string, detail?: string) {
    super(HttpStatusCodes.CONFLICT, message, detail);
  }
}
