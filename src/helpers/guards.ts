export function isString(value: unknown): value is string {
  const string: boolean = typeof value === 'string';

  return string;
}
