module.exports = {
  root: true,
  parser: '@typescript-eslint/parser',
  parserOptions: {
    ecmaVersion: 2022,
    sourceType: 'module',
    project: ['./tsconfig.json', './tests/tsconfig.json'],
  },
  env: { node: true, es2022: true },
  plugins: ['@typescript-eslint', 'prettier'],
  extends: [
    'eslint:recommended',
    'plugin:@typescript-eslint/recommended',
    'plugin:prettier/recommended',
  ],
  rules: {
    'prettier/prettier': 'error',
    // Type-aware. Catches a promise handed to an API that discards it, so the rejection becomes an
    // unhandledRejection and whatever the caller owned (an exit, a response) is stranded. Opt into
    // the single rule rather than `recommended-type-checked`, whose stricter `any`/`await` rules
    // would flag a pile of unrelated pre-existing code.
    '@typescript-eslint/no-misused-promises': 'error',
    '@typescript-eslint/no-explicit-any': 'error',
    '@typescript-eslint/no-unused-vars': [
      'error',
      {
        argsIgnorePattern: '^_',
        varsIgnorePattern: '^_',
      },
    ],
  },
  ignorePatterns: ['dist/'],
  overrides: [
    {
      files: ['tests/**/*.ts'],
      // vitest globals (globals: true in vitest config) — eslint has no vitest env
      globals: {
        suite: 'readonly',
        test: 'readonly',
        describe: 'readonly',
        it: 'readonly',
        expect: 'readonly',
        vi: 'readonly',
        beforeAll: 'readonly',
        afterAll: 'readonly',
        beforeEach: 'readonly',
        afterEach: 'readonly',
      },
      rules: {
        '@typescript-eslint/no-explicit-any': 'off',
      },
    },
  ],
};
