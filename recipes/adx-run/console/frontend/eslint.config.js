import globals from 'globals';
export default [
  {
    files: ['*.js', '*.cjs'],
    languageOptions: { globals: globals.browser },
    rules: {
      'no-undef': 'error',
      'no-unused-vars': [
        'error',
        { ignoreRestSiblings: true, args: 'after-used', argsIgnorePattern: '^_', caughtErrors: 'none' },
      ],
      'no-dupe-keys': 'error',
      'no-unreachable': 'error',
      'no-import-assign': 'error',
    },
  },
  { files: ['*.cjs'], languageOptions: { sourceType: 'commonjs', globals: globals.node } },
];
