import { BadRequestError } from './errors';
import { z } from 'zod';

// zod throws a plain ZodError, which the error handler would answer with 500. Input errors are 400s.
export function parseInput<T extends z.ZodType>(schema: T, input: unknown): z.infer<T> {
  const result = schema.safeParse(input);

  if (!result.success) throw new BadRequestError(z.prettifyError(result.error));

  return result.data;
}
