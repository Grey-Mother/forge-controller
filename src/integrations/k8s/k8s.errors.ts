import { ApiException } from '@kubernetes/client-node';
import { AppError, BadRequestError } from '../../helpers/errors';
import HttpStatusCodes from 'http-status-codes';

// The API server rejects bad input (a malformed label selector, an invalid label or env name) with these.
const CLIENT_INPUT_CODES: ReadonlySet<number> = new Set([
  HttpStatusCodes.BAD_REQUEST,
  HttpStatusCodes.UNPROCESSABLE_ENTITY,
]);

export function hasStatus(err: unknown, code: number): boolean {
  return err instanceof ApiException && err.code === code;
}

export function isInputRejection(err: unknown): err is ApiException<unknown> {
  return err instanceof ApiException && CLIENT_INPUT_CODES.has(err.code);
}

// The API server answers errors with a Status object; the client hands its body over as text.
function statusMessage(body: unknown): string | undefined {
  try {
    const parsed: unknown = typeof body === 'string' ? JSON.parse(body) : body;

    if (typeof parsed === 'object' && parsed !== null && 'message' in parsed) {
      const { message } = parsed;
      if (typeof message === 'string' && message) return message;
    }
  } catch {
    // Not JSON: fall through to the generic message.
  }

  return undefined;
}

/**
 * Turns an API-server rejection of the caller's input into a 400 with the server's reason (a bad
 * label selector, say). JobsRepository.create turns its own rejections into server errors first.
 * Anything else (403 from our own RBAC, 5xx, network errors) is left as is and answered with 500.
 */
export function toAppError(err: unknown): AppError | undefined {
  if (!isInputRejection(err)) return undefined;

  return new BadRequestError(
    statusMessage(err.body) ?? 'Kubernetes rejected the request',
    err.message,
  );
}
