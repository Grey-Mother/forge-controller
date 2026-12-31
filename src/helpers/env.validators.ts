import { makeValidator, BaseValidator } from 'envalid';

export function isPositive(value: number): boolean {
  const positive: boolean = value > 0;

  return positive;
}

// NOTE: Kubernetes rejects an activeDeadlineSeconds of 0, so it must be at least 1.
export const positiveInt: BaseValidator<number> = makeValidator<number>((input: string): number => {
  const coerced: number = Number(input);

  if (!Number.isInteger(coerced) || !isPositive(coerced))
    throw new Error(`Expected a positive integer, got "${input}"`);

  return coerced;
});

// NOTE: 0 would loop with no pause or mean "no timeout"; Node fires a longer timer at once.
const MAX_TIMER_MS: number = 2_147_483_647;

export const timerMs: BaseValidator<number> = makeValidator<number>((input: string): number => {
  const coerced: number = Number(input);

  if (!Number.isInteger(coerced) || !isPositive(coerced) || coerced > MAX_TIMER_MS)
    throw new Error(`Expected an integer from 1 to ${MAX_TIMER_MS} (ms), got "${input}"`);

  return coerced;
});

// NOTE: envalid's str() accepts ""; a topic name must not be empty.
export const nonEmptyStr: BaseValidator<string> = makeValidator<string>((input: string): string => {
  if (!input) throw new Error('Expected a non-empty string');

  return input;
});
