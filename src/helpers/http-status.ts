import { StatusCodes } from 'http-status-codes';

export function isSuccess(status: number): boolean {
  const success: boolean = status >= StatusCodes.OK && status < StatusCodes.MULTIPLE_CHOICES;

  return success;
}
