import { makeValidator, BaseValidator } from 'envalid';

function isPositive(value: number): boolean {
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

// A timer delay in ms. At least 1: a 0 retry interval would loop with no pause, and a 0 timeout
// means "none". At most 2^31-1: Node clamps a longer timer to 1ms, so it would fire at once.
const MAX_TIMER_MS: number = 2_147_483_647;

export const timerMs: BaseValidator<number> = makeValidator<number>((input: string): number => {
  const coerced: number = Number(input);

  if (!Number.isInteger(coerced) || coerced < 1 || coerced > MAX_TIMER_MS)
    throw new Error(`Expected an integer from 1 to ${MAX_TIMER_MS} (ms), got "${input}"`);

  return coerced;
});

// envalid's str() accepts ""; a topic name must not be empty.
export const nonEmptyStr: BaseValidator<string> = makeValidator<string>((input: string): string => {
  if (!input) throw new Error('Expected a non-empty string');

  return input;
});
